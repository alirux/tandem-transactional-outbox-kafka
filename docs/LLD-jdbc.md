# Tandem — `tandem-jdbc` LLD

**Version:** 0.1 (Draft)  
**Module:** `tandem-jdbc` · package `com.codingful.tandem.jdbc`  
**Depends on:** `tandem-core` + JDBC (`java.sql`, JDK). **No Kafka** (the relay publishes via the
`OutboxDispatcher` port, implemented by `tandem-kafka`). No metrics library (calls the
`TandemMetrics` port). Minimal client footprint (§1.3).  
**Resolves:** Q8 (bucket model — already decided), Q9 (transaction boundaries), Q10 (batch ordering
on failure), Q11 (head-of-chain / poison), Q12 (cleanup), Q13 (backoff). See [open-questions-lld.md](open-questions-lld.md).

`tandem-jdbc` is the JDBC persistence adapter: the **write-side insert** (used by the client) and
the **relay engine** (poll/publish-coordinate/mark, lease, bucket assignment, cleanup). It
implements `OutboxRepository`, `OutboxStore`, `ReplayService`.

---

## 1. Schema

The `outbox` table is defined in HLD §5.1 (note the `bucket SMALLINT NOT NULL` column). It also
carries a nullable **`correlation_id VARCHAR(255)`** column with a plain B-tree index
(`idx_tandem_outbox_correlation`), written at insert from `headers['correlation-id']` (§2) and
serving the Admin API's incident-time search (HLD-tracing §4.1). A real column rather than an
expression index over the `headers` JSONB, specifically so it ports to MySQL 8 unchanged (§5, where
neither expression nor partial indexes exist); the index is deliberately **not** partial for the same
reason, even though `WHERE correlation_id IS NOT NULL` would be smaller on PostgreSQL.

The relay adds two tables, used **only under the `LEASE` coordination mode** (§3.2) — i.e. whenever more than
one relay instance runs against the outbox, whether those instances are embedded in a horizontally-
scaled client or standalone processes. Under `SINGLE` (a single relay instance) there are no tables:
the instance owns all buckets in-process.

```sql
-- Bucket ownership under LEASE coordination (§3.2, §4.3). One row per virtual bucket.
CREATE TABLE tandem_bucket_lease (
    bucket       SMALLINT     PRIMARY KEY,   -- 0 .. B-1
    owner        VARCHAR(64),                -- worker id; NULL = free
    lease_until  TIMESTAMPTZ,                -- ownership expiry; renewed on heartbeat
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
-- Seeded with B rows (0 .. B-1) at setup.

-- Relay-instance presence, decoupled from bucket ownership (§3.2). One row per live instance, renewed
-- each heartbeat; self-registered at runtime (not seeded). Makes a zero-owned joiner visible to peers'
-- fair-share count, so an incumbent holding every bucket rebalances instead of starving the newcomer.
CREATE TABLE tandem_relay_member (
    owner        VARCHAR(64)  PRIMARY KEY,   -- matches tandem_bucket_lease.owner
    lease_until  TIMESTAMPTZ  NOT NULL,      -- presence expiry; renewed on heartbeat
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

`B` (virtual bucket count, default 256) is **immutable** after first deploy (B5): changing it
re-maps aggregates across buckets and would split an aggregate's events across workers. To change
`B`, drain all PENDING under the old `B` first, then switch.

Because `B` is split across two configured sides (the write-side `JdbcOutboxRepository` and the relay
`RelayConfig`) that are often separate processes, a divergent value would make the write-side insert
into buckets the relay never polls — silently stopping delivery. The **bucket-count guard** persists
the effective `B` in a small metadata table and fails fast on divergence, on both sides:

```sql
-- Cross-cutting metadata, keyed by name. Holds `bucket_count` (the effective B). NOT seeded here:
-- the guard seeds it on first startup with the operator's configured B, so a fresh DB with a
-- non-default B is correct without editing the DDL. A pre-guard database has the row seeded on first
-- startup under the new version (additive, backward/forward compatible — HLD §1.4).
CREATE TABLE tandem_meta (
    key         TEXT         PRIMARY KEY,
    value       TEXT         NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

Unlike the two `LEASE` tables, `tandem_meta` is part of the **core** schema (present in every
deployment, both coordination modes) since the write-side relies on it too. Its full design — the
pure `BucketCountReconciliation` strategy and `BucketCountStore` port in `tandem-core`, the
`JdbcBucketCountStore` adapter and `BucketCountGuard` orchestrator in `tandem-jdbc`, the atomic
seed-if-absent and the concurrency handling — is in [LLD-bucket-count-guard.md](LLD-bucket-count-guard.md).
Re-sharding (an intentional change of `B`) is a separate future feature, never something the guard
accepts.

**Bucket computation** (`tandem-jdbc`, at insert): computed **in Java** via the core
`BucketHash.bucketFor(aggregateId, B)` (64-bit FNV-1a + `Math.floorMod`; LLD-core §4) and bound as a
plain `SMALLINT` parameter in the INSERT. It is **engine-independent** (identical on PostgreSQL and
MySQL) and **stable across DB major-version upgrades** — no `hashtextextended`/`CRC32`, no `abs()`
overflow, and the in-memory test adapter computes the same value. The client's `OutboxMessage` never
carries `bucket`.

### 1.1 Indexes

All but one index on `tandem_outbox` are **partial**, which is the design decision worth recording:
each serves a query the relay or the metrics tick runs constantly, and restricting it to the relevant
status keeps it small even as `DONE` rows accumulate between cleanup passes.

| Index | Serves | Restricted to |
|---|---|---|
| `idx_tandem_outbox_dispatch` | the bucket poll, by bucket then id | `PENDING` |
| `idx_tandem_outbox_pending_id` | the simple form of the claim (§3.3), and a 1.0 relay's: their `ORDER BY id`, without the delivered rows the primary key carries. `idx_tandem_outbox_fresh` cannot serve it: the simple form also takes the rows put off | `PENDING` |
| `idx_tandem_outbox_aggregate` | the head-of-chain / poison check per aggregate ([HLD-relay-engine.md](HLD-relay-engine.md) §3, E2) | `PENDING`, `IN_FLIGHT`, `FAILED` |
| `idx_tandem_outbox_backoff` on `(next_attempt_at)` (v7, since 1.1) | the claim's rows put off that are due, and its list of aggregates whose head waits for its next attempt (§3.3) | `PENDING` with a `next_attempt_at`, so a row that never waited has no entry |
| `idx_tandem_outbox_fresh` on `(id)` (v8, since 1.1) | the claim's rows other than those put off, in `id` order (§3.3) | `PENDING` without a `next_attempt_at`, or with a failed attempt |
| `idx_tandem_outbox_inflight` | the ~5 s lease-reclaim over expired leases | `IN_FLIGHT` |
| `idx_tandem_outbox_failed` | the metrics tick's `failed.count` and `blocked.count` readings | `FAILED` |
| `idx_tandem_outbox_correlation` | the Admin API's incident-time search by correlation id | *(not partial, see above)* |

### 1.2 Column semantics

| Column | Purpose |
|---|---|
| `id` | Auto-increment surrogate; used as global tie-break for `ORDER BY` in relay |
| `aggregate_id` | Business identity of the aggregate; Kafka message key |
| `aggregate_type` | Routes to Kafka topic: `kebab-case(aggregate_type)` + suffix `-topic` by default (e.g. `Order` → `order-topic`); see LLD-kafka §5 |
| `type` | CloudEvents `type`, the event type (e.g. `com.acme.order.placed`); captured at produce time, mapped to the CloudEvent at publish (HLD §4.8) |
| `bucket` | Virtual bucket `Math.floorMod(fnv1a64(aggregate_id), B)`, computed **in Java** by `tandem-jdbc` at insert (engine-independent; [HLD-relay-engine.md](HLD-relay-engine.md) §2); the unit of worker ownership. All events of an aggregate share a bucket |
| `seq` | The application's number for the event, or `NULL` where the row declares none (HLD §4.2); enforced by `UNIQUE(aggregate_id, seq)`, which a `NULL` sits outside. No default: an INSERT that leaves it out stores `NULL` |
| `payload` | Event data. The core treats it as `byte[]` produced by a pluggable `PayloadSerializer` (no JSON library forced on the client, HLD §1.3). Stored as `JSONB` (readable/inspectable), so it must be valid JSON: a binary format (Avro/Protobuf) is encoded into JSON by the application, for instance as a base64 string. A `BYTEA` column is not supported, since the bundled adapters bind and read the column as JSON; the `BYTEA` mention in the comment of the `v1` changeset is immutable with that changeset and does not describe a supported option. Becomes CloudEvents `data`. |
| `headers` | Optional Kafka headers (e.g. `correlation-id`, `traceparent`); merged alongside the CloudEvents `ce_*` headers. Also where the payload's content type is stored: the `content-type` entry becomes CloudEvents `datacontenttype`, `application/json` when absent. The reserved names are listed in HLD-write-side-sdks §4.4 |
| `status` | State machine: `PENDING → IN_FLIGHT → DONE` / `FAILED`; `FAILED → DISCARDED` by the Admin API; `IN_FLIGHT → DISCARDED` by the relay, when a failure handler gives the event up (since 1.1); back to `PENDING` by a replay. See HLD §5.3 |
| `locked_by` | Worker identity (e.g. `worker-0@hostname`); enables lease-based failover. A long instance id is shortened (its tail is kept) to fit the column |
| `locked_until` | Lease expiry timestamp; if elapsed, another worker can reclaim the row |
| `attempts` | Publish attempts in the **current** delivery round; used for backoff and max-retry threshold. Reset by a replay; for the lifetime count of operator replays see `replays` |
| `replays` | How many times an operator has replayed this row, `0` if never. Survives a replay (unlike `attempts`), giving the audit trail on the row ([HLD-admin-api.md](HLD-admin-api.md) §3) and letting the relay tell a replay from a write-side ordering violation ([HLD-seq.md](HLD-seq.md) §6.2) |
| `last_error` | Error message from the last failed attempt; operational diagnostics. Read by nothing functional, only by the operator through the Admin API, which is why a replay keeps it ([HLD-admin-api.md](HLD-admin-api.md) §6.1) |
| `next_attempt_at` | Earliest timestamp for the next attempt: a retry (exponential backoff), or a row put off because its destination had stopped, with `attempts` still 0. A row woken when that destination answered again has it one day earlier than it was (§3.6), so before `created_at` for a recent one. Delivery leaves it as it is, and the Admin API shows it so |
| `created_at` | Insertion timestamp; used for lag age metrics and the retention cleanup (HLD §4.7) |
| `discard_reason` | Why the row was discarded: supplied by the operator when the Admin API discards a `FAILED` row (HLD-admin-api §6.1), or by the relay's failure handler, whose reasons start with `relay: ` (since 1.1). Distinct from `last_error`, which stays the original delivery failure: the two answer different questions and neither overwrites the other. A replay clears it, so it is set on a `DISCARDED` row only |
| `correlation_id` | Searchable copy of `headers['correlation-id']`, in its own indexed column so the list view can return it without reading the JSONB (HLD-tracing §4). `headers` stays the source of truth for what reaches Kafka. `NULL` for rows written with tracing off. Bounded length on purpose: the value typically arrives from outside the application, so it is untrusted input and must not widen an index without limit |

**Status transitions.** A replay (Admin API or `ReplayService`) resets a `DONE` or `FAILED` row to `PENDING`: it resets `attempts`, `next_attempt_at` and the lease, counts the replay in `replays`, clears `discard_reason` and keeps `last_error` ([HLD-admin-api.md](HLD-admin-api.md) §6.2). It resets a `DISCARDED` row the same way, but only when the criteria list that status: without statuses a replay takes `DONE` and `FAILED` only. These are the only backward transitions. A replay skips a row with a later row of its aggregate still `IN_FLIGHT`: the claim waits only on earlier rows, so the replayed row would be published after that successor. `DISCARDED` is reached through the Admin API discard of a `FAILED` row, or from `IN_FLIGHT` through the relay's failure handler (§3.4.2).

### 1.3 `tandem_meta` keys

`tandem_meta` holds four keys today: `bucket_count` (the single value the write-side and the relay
must agree on), `relay_paused` (the whole-relay desired state the Admin API writes and every instance
re-reads on its control tick), `coordination` (`SINGLE` or `LEASE`, written by the relay at startup so
the Admin API knows which per-bucket endpoints this deployment can answer), and
`relay_heartbeat_interval_seconds` (the cadence the heartbeat below is judged against). They share one
key/value table rather than getting dedicated ones for a specific reason: **it is the only place a
`SINGLE`-mode deployment can be reached at all.** `tandem_bucket_lease` exists only under `LEASE`, so a
pause stored there would never reach a `SINGLE` relay, and a new table per setting would either
duplicate this one or repeat that same mistake. The same table also carries the relay's liveness
heartbeat (the `updated_at` of the `coordination` row), which is what lets the Admin API report a dead
relay under either coordination mode ([HLD-admin-api.md](HLD-admin-api.md) §4.1). It is deliberately **not** seeded: the bucket-count
guard writes the row on first startup from whatever the operator configured, so a fresh database with
a non-default `B` is correct without anyone editing the schema, unlike the lease table, whose row
count must equal `B` and is therefore seeded.

---

## 2. Write-side — `JdbcOutboxRepository` (implements `OutboxRepository`)

Runs inside the caller's transaction (the client's `@Transactional`); never opens its own.

```sql
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, type, bucket, seq, payload, headers, correlation_id)
VALUES (?, ?, ?, ?, ?, ?, ?, ?);
```
- `bucket` is computed in Java from `aggregate_id` (§1).
- `payload` is the `byte[]` from the `PayloadSerializer`, bound as JSON text into the `JSONB` column; a `BYTEA` column is not supported (§1.2).
- **`contentType`, when set, is merged into `headers["content-type"]`** before the INSERT — the key the
  relay reads for the CloudEvents `datacontenttype` (LLD-kafka §3.2). The typed field is the **single
  source of truth**: if a `content-type` entry is also present in `headers`, the field overrides it. An
  empty field counts as not set, and overrides nothing. No dedicated
  column (Pareto). (Causation is not handled here: it belongs to the opt-in causal-ordering feature,
  LLD-core §1.3.)
- A `UNIQUE(aggregate_id, seq)` violation is translated to `DuplicateSeqException` (Q5). A failed
  `insertAll` batch names an event only when it is certain which one failed: the batch held just that
  event, or it repeats an `(aggregate_id, seq)` of its own. Otherwise the exception names the batch: a
  driver reports a failed batch as a whole (PostgreSQL marks every statement `EXECUTE_FAILED`), so the
  event bound last is not necessarily the one at fault.
- **A message the relay could never publish is refused before anything is written**: one whose
  `dataschema` header is not a URI, since building its CloudEvents envelope would fail for good and leave
  the row `FAILED`, blocking its aggregate. The insert throws `IllegalArgumentException`, and an
  `insertAll` with one such message writes none. It is checked on insert rather than when the message is
  built, because the relay rebuilds every row it claims through the same builder (§3.3): a row stored
  that way by another writer is still read, and fails alone on the relay.
- **A text field holding an unpaired surrogate is refused the same way**: aggregate id and type, event
  type, content type, header names and values. Such a string has no UTF-8 form, and both the bucket and the
  driver would encode it as `?`: the row would hold another value, and two aggregates could become one.
  Trace headers captured at insert are not checked, since they must never fail the application's
  transaction.
- **A payload that is not UTF-8 is refused the same way**, with an `IllegalArgumentException` before
  anything is written. The payload is bound as text, and a lenient decoder would replace the bytes it
  cannot read, storing and publishing valid JSON that is not what the application wrote. Whether the text
  is JSON is left to PostgreSQL.
- **A failed insert never lets out what the events hold.** The driver's message quotes bound values
  (PostgreSQL prints a failed batch entry's whole statement, payload and headers included, and a JSON
  error's context quotes the payload), and applications log the exceptions they receive. So the
  exception's cause is the driver's exception without its text: an `SQLException` with the same SQLState,
  vendor code and stack trace. The SQLState also closes the exception's own message. What the text would
  have added goes to `TRACE`, structural only (HLD-logging): one line with the SQLState, vendor code, the
  driver's batch entry index and the constraint name, and one per event of the batch with its position,
  `aggregate_id`, `seq`, `payloadBytes` and `headerNames`, so the failed entry maps to its event.
- **Optionally, one `pg_notify` follows the insert** on the same connection, telling the relay which
  buckets this call wrote (`Wakeup.PG_NOTIFY`, §3.10). Off by default; when on it is one statement per
  call, over the distinct buckets, so a batch costs the same round trip as a single row.
- `insertAll` batches multiple messages via JDBC batch in the same transaction.
- **`seq` is always bound**, to SQL `NULL` for an `unsequenced()` message ([HLD-seq](HLD-seq.md) §4.1).
  Both modes share the one statement, so one `insertAll` batches them together in the collection's
  order. A failure reports the `seq` of such a message as `none`, never a number: printing `0` would
  send whoever reads the failure looking for a row that does not exist.

**A message built with `lockedWrite()` makes `insert`/`insertAll` take `pg_advisory_xact_lock(hashtext(aggregate_id))`
on the same connection, right before the row's INSERT** ([HLD-seq](HLD-seq.md) §4.2):

```sql
SELECT pg_advisory_xact_lock(hashtext(?));
```

Transaction-scoped — PostgreSQL releases it automatically at commit or rollback, so there is no
corresponding unlock statement. Independent of the `seq` mode: any of the three combines with it or not.
Two consequences the adapter carries:

- **`insertAll` locks every aggregate the batch needs once each, in sorted aggregate id order,
  before inserting anything.** That is the deadlock guard a transaction taking several advisory locks
  needs (two transactions locking the same two aggregates in reverse order deadlock otherwise); within
  one batch the adapter can enforce it, since it sees the whole batch before issuing any statement.
- **It cannot enforce that ordering across separate `insert` calls in one caller transaction.** A
  caller issuing several such calls across aggregates within its own `@Transactional` is responsible
  for the same sorted-order rule itself.

**Optional Lamport advance — RESERVED, not implemented** ([HLD-causal-ordering.md](HLD-causal-ordering.md) §0;
§3.1). No `tandem_aggregate_clock` table and no `lamport` column exist in the shipped DDL, and
`JdbcOutboxRepository` contains none of the code below. It is specified here so that building the
feature is an additive change. Were it built: before the outbox
INSERT, advance the per-aggregate clock with an atomic upsert and write the result to
`outbox.lamport` — all in the same domain transaction. The `tandem_aggregate_clock` row lock
serializes the advance regardless of the client's locking strategy:
```sql
INSERT INTO tandem_aggregate_clock (aggregate_id, lamport)
VALUES (?, GREATEST(0, ?) + 1)
ON CONFLICT (aggregate_id) DO UPDATE SET lamport = GREATEST(tandem_aggregate_clock.lamport, ?) + 1
RETURNING lamport;
```
`:inbound` is the `CausalContext` inbound timestamp (0 if none). When the feature is **off**,
this step is skipped entirely (no `tandem_aggregate_clock` table, no upsert) — zero cost (§1.3).

**Optional trace/correlation capture (only when tracing is enabled, HLD-tracing.md §5, §9).** After
the `contentType` merge, `insert`/`insertAll` call `TracePropagator.capture()` and merge the result
into `headers` for any key **not already present** — an explicit header the caller set (e.g. a
hand-set `correlation-id`) is never overwritten by captured context. Guarded by
`TracePropagator.isEnabled()`: when disabled (the default `TracePropagator.NOOP`, wired by the 2-arg
constructor), no context lookup happens and no map is built (§7 cost table). A manually-assembled
repository passes a real propagator to the 3-arg constructor; real adapters ship in
`tandem-spring-producer` / `tandem-tracing-otel`.

**The `correlation_id` column is filled from the headers just computed**, never from a separate
source — so the indexed copy and the header that reaches Kafka can never disagree (HLD-tracing §4.1).
The value is **truncated** to `MAX_CORRELATION_ID_LENGTH` (255 code points, the column width, so the
cut never falls inside a character; HLD-write-side-sdks §4.1) rather than rejected: it normally originates outside the application (an inbound HTTP header, a consumed
message), so it is untrusted input, and an over-long value must not fail the caller's *business*
transaction — the insert shares it. The `headers` copy keeps the full value; it is not indexed. The
column stays `NULL` when no correlation id is present, which is every row when tracing is off. A
search by correlation id (`JdbcOutboxQuery`) truncates the searched value the same way, so the value an
operator copies in full from the inbound request still finds its rows.

---

## 3. Relay engine

### 3.1 Worker model & lifecycle

- A **WorkerPool** of `workersPerInstance` threads (default 4, independent of the host's CPU
  count: a worker spends its cycle waiting on the database, and more workers mean more claims for the same rows,
  [relay-sizing.md](relay-sizing.md) §2), **platform threads and
  deliberately so** ([virtual-threads-decision.md](virtual-threads-decision.md)): the dispatch port is
  asynchronous, so no thread is held per in-flight message, and a measured comparison found nothing
  to win. Each worker owns a subset of buckets and runs the poll loop. The loop **claims and
  dispatches back-to-back while work remains**, re-claiming as in-flight slots free (§3.4); the idle
  backoff is applied *only* when a claim returns no rows — it is **not** a per-batch sleep. A fixed
  per-cycle sleep would cap a shard at `batch_size / pollInterval` (e.g. 1 000/s), an order of
  magnitude under the throughput target (HLD §10); the continuous claim-while-busy loop removes that
  ceiling.
- **All four waits live in one place** (`PollBackoff`): the loop reports what each cycle did (rows
  claimed, publishes still in flight, or an exception) and is told how long to wait, so no timing
  policy sits in the worker loop itself. The four are: nothing at all after a claim that filled its
  capacity, 5 ms while the worker's own publishes drain, the idle backoff below, and the failure backoff
  further down. A claim that found rows but left room took every row claimable at that moment, so while
  its sends are in flight the next cycle waits the 5 ms draining pause instead of claiming at once; a
  send that settles ends that pause early (below).
- **While draining, the 5 ms pause paces the flush, not the claim.** A claim that found nothing while
  nothing settled is repeated on a ramp of its own, from `pollIntervalFloor` to `pollInterval` like the
  idle backoff below, and the cycles in between only flush, which costs no query when no outcome is
  waiting. A send held by a slow or unreachable broker (up to `delivery.timeout.ms`) therefore leaves
  its worker querying no more often than an idle one, instead of every 5 ms for the whole outage. Any
  outcome written, a claim that returns rows, a wakeup or a failed cycle makes the next cycle claim:
  an ack is what makes its aggregate's next row claimable. A cycle that writes acks claims in any case,
  in the same transaction (§3.4.1). The ramp is separate from the idle one, so
  a drain still does not count as idleness.
- **The idle backoff is adaptive**: it starts at `pollIntervalFloor` (default 10 ms)
  after any claim that returned rows, and grows by `pollBackoffFactor` (default 2.0) on each
  consecutive empty claim up to `pollInterval` (default 100 ms). So a bucket under a live stream is
  re-checked at the floor, and one that has genuinely gone quiet settles at the ceiling instead of
  querying at the floor for ever. This is what separates the two things the single interval used to
  tie together (dispatch-latency.md §1): **discovery latency for the common case** is set by the
  floor, while **the idle query load and the worst case** stay bounded by `pollInterval`, which is
  why the ceiling remains the value an operator sizes against. Setting the floor equal to the ceiling
  restores a fixed interval exactly.
- **The idle wait is never taken over an unwritten outcome.** The last run can end after the cycle's
  flush and before the loop reads the in-flight count, which then reads zero. The run's end signals its
  worker (below), after its outcomes are queued, and the signal flag stays set until the next wait reads
  it: that wait returns at once, and the cycle after it writes the outcome instead of holding its row
  `IN_FLIGHT`, and its aggregate with it, for up to `pollInterval`.
- **The idle wait is a bounded wait, not a bare sleep** (§3.10). A worker waits on a signal flag of
  its own with exactly the timeout the backoff computed, so a wakeup for one of its buckets ends the
  wait immediately. The worker's own sends signal it too: a run that ends (with the default run, a send
  that settles) wakes its worker, so the cycle that writes the ack and claims the aggregate's next row
  comes as soon as the ack does, not after the remaining pause. With the default `WakeupSource.NONE` and
  nothing in flight nothing signals, and the wait behaves as a plain sleep. A settled send does not count
  as an empty claim for the idle ramp either: the cycle it causes comes a few milliseconds after the
  claim that found rows, and counting it would bring the long waits forward by as much. **The signal
  ends the wait but does not reset the ramp**: the claim that follows does, and only if it finds something. A wake that claims nothing therefore leaves the worker
  where it was instead of pinning it at the floor, which is what keeps a burst of signals for rows this
  worker has already taken from turning its backoff off altogether. `pollInterval` therefore
  stays the ceiling on discovery latency in **every** configuration, wakeup or not, which is the
  single property that keeps the whole mechanism off the correctness path.
- **Every idle wait carries ±20% jitter.** It only stops workers that started in the same instant
  from polling in lockstep for the life of the relay, which would concentrate
  `instances × workersPerInstance` queries into periodic bursts. The narrow band is deliberate: it
  is below the growth factor, so the ramp still climbs strictly monotonically, and an idle wait can
  never collapse towards zero and turn the loop into a spin. Unlike the failure backoff below, the
  jitter is *not* clamped at the ceiling: the idle worst case is `pollInterval` + 20%, as it always
  was.
- **A cycle that *throws* backs off exponentially instead**, from `pollInterval` and not from the
  floor (a broken database is the one case where the relay must back away rather than lean in),
  doubling, capped
  at `reclaimInterval` (5 s by default) and reset by the first cycle that completes. This is a
  per-worker counter held in the loop's own frame — never shared state. Under a database outage the
  fixed `pollInterval` retry meant every worker re-querying and logging a stack trace ten times a
  second, turning an outage into a log flood on top of itself; recovery stays bounded by
  `reclaimInterval`, the cadence the relay already uses for its own coordination work, so this
  introduces **no new configuration knob** (HLD §1.1). The cap is a hard ceiling — jitter is applied
  before the clamp, so a saturated worker waits within 20% *below* it, never past it.
- **Start is all or nothing.** `start()` validates the configuration, the maintenance intervals included,
  before any thread runs. A start that still fails once the workers are running (a wakeup driver missing
  from the classpath, say) stops what it started before rethrowing, so the pool is left stopped and a later
  `start()` begins afresh rather than returning on a half-started relay. Each start is a new **run**: a
  worker that outlived its `stop()` (blocked in I/O that ignores the interrupt, past the join timeout)
  exits once it unblocks instead of joining the next run, and is never restarted into it. Its late
  outcomes are harmless, being fenced to their claims (§3.4.1, §3.4.2).
- **Supervised threads (coverage must not be silently lost).** Each worker's poll loop runs inside a
  `try/catch` that never lets an uncaught exception kill the thread silently: a per-iteration error is
  logged and the loop continues (after a short idle backoff). The steps of a cycle (record
  deliveries and claim, then record failures) are each attempted whatever the others do. With a
  `JdbcOutboxStore` the deliveries and the claim are one transaction (§3.4.1), so when it fails the
  deliveries are written again on their own: a claim that keeps failing never leaves delivered rows
  `IN_FLIGHT` for their lease to hand back, nor a refused write of acks the failures behind it; a failed
  step makes the cycle a failed one for the backoff. A fatal/unexpected death **restarts the
  worker thread** so its buckets are not abandoned. The restart reuses the same `RelayWorker`, so a
  publish the failure interrupted must not keep its in-flight slot: a dispatcher that throws an `Error`,
  or returns no future, has the row handed to the failure path first, retried like any other failed
  publish, and its run ended, the rows it never sent returned to `PENDING` with those of the batch's runs behind it
  (with a `JdbcOutboxStore`; any other store leaves these to their lease); only then does the `Error` end
  the thread (the worker's, or the run sender's for a run's later row, which its executor replaces). This matters most under the **`SINGLE`** coordination
  mode (§3.2), which has no `tandem_bucket_lease` table to self-heal — a worker thread that died without
  restart would leave its buckets permanently uncovered, visible only as rising `lag.age_seconds`. (Under
  **`LEASE`** a dead *instance* still self-heals via lease expiry, §3.2; the `bucket.uncovered` metric is
  derived from `tandem_bucket_lease` and so reports coverage only under `LEASE` — under `SINGLE`,
  supervised restart is what keeps coverage, and lag age is the backstop signal. Note the two are
  independent recovery layers: within an instance, supervised restart covers a dead *thread*; across
  instances, `LEASE` covers a dead *instance*.) If a worker cannot be restarted, the pool escalates by
  failing the process rather than running with a coverage gap.
- **Graceful shutdown:** stop polling; no further row of a claimed run is sent, and each worker waits
  **up to 5 s** for its sends in flight to settle, then writes the acks it holds as `DONE`, the failures
  as retry or `FAILED`, and returns the rows its runs never sent to `PENDING` (with a failure handler, also a
  failed row it has not judged yet, LLD-failure-handler §5; the acks and the rest each
  attempted whatever the other does, a refusal logged as a `WARN`, never taken for a worker death). Then
  wait for a bucket heartbeat already running (bounded, like the worker join: the interrupt does not stop
  a JDBC call blocked in I/O, and a heartbeat finishing after the release would register the stopped
  instance again and claim buckets nobody serves until their lease expires), release owned buckets
  (`LEASE` mode; no-op under `SINGLE`), then close. A send still without an outcome after the 5 s keeps
  its row `IN_FLIGHT`, and the lease reclaim (§3.5) recovers it: no event is lost.
- **A failure handler runs on the worker's thread (since 1.1).** `WorkerPool.Builder.failureHandler` is asked
  once a row's retries are over (§3.4.2). Every start gives its workers one `DiscardGuard`, which limits the
  discards of the instance; the maintenance thread checks every `reclaimInterval` whether a suspended guard may
  allow them again, as a tick of its own that a failed reclaim does not skip (LLD-failure-handler §3).
- **Connections:** plain pooled connections (HikariCP or the app's `DataSource`). **No dedicated/affined
  connection** is required (the bucket-lease design removed the advisory-lock connection-affinity of the
  rejected claim model).
- **Each relay operation commits itself, whatever the pool's autocommit setting.** Claim, ack, retry,
  reclaim, cleanup and the lease heartbeat are each a transaction of their own (Q9), and they run on the
  relay's threads, never inside an application transaction. On a pool that hands out connections with
  autocommit off (a common setting where Hibernate manages transactions) the relay commits each
  operation, and rolls it back if it fails: otherwise the pool would roll the work back on return, and
  every claimed event would be published again on every cycle without ever reaching `DONE`. The relay
  leaves the connection's autocommit as the pool configured it, since the setting belongs to the
  application's pool, with one exception: the worker's mark `DONE` and claim are two statements of one
  transaction (§3.4.1), so on a connection in autocommit mode it turns autocommit off for them and
  restores it before the connection goes back to the pool. An operator's actions are transactions of their own too, and commit the same way: replay
  (`JdbcReplayService`), discard (`JdbcDiscardService`), pause and release (`JdbcRelayControl`), and the
  bucket-count seeding at startup (`BucketCountGuard`). Their javadoc says not to call them inside a
  transaction of the application's, since on a `DataSource` that hands back that transaction's
  connection the commit would confirm it too. The write side is the opposite case: its insert belongs to
  the caller's transaction, and it never commits.
- **Admin-API pause (HLD-admin-api §4.1) is a cached read, never a hot-path query.** A `RelayControlSource`
  refreshes the desired whole-relay/per-bucket pause state on the same maintenance cadence as
  `heartbeatTick`/`reclaimTick` (`reclaimInterval`, 5 s by default); `sliceFor()` consults the cached
  result on every claim, so pause support costs nothing beyond that one periodic query — the claim loop
  itself (§3.1, continuous while busy) never touches the database for it. `RelayControlSource.NOOP`
  keeps this a no-op where no `DataSource` is available (the basic-round convenience constructor).
- **The same tick also heartbeats, for `RelayStatus.state == DOWN` (HLD-admin-api §4.1).**
  `controlTick` calls `RelayControlSource.heartbeat()` right after `refresh()` — one more UPDATE of
  a single already-written row (`tandem_meta.coordination.updated_at`), same cadence, same
  connection cost class. Unlike `refresh()`'s pause state, this is unconditional on coordination
  mode: `SINGLE` heartbeats exactly like `LEASE` does, closing the gap where only `LEASE`'s
  `tandem_relay_member` gave an admin any liveness signal at all. `JdbcRelayControlSource` also
  publishes its own cadence once at `onStart()` (`relay_heartbeat_interval_seconds`, in whole seconds
  rounded up, so a sub-second `reclaimInterval` never publishes `0`), so the admin can compute a
  staleness threshold instead of guessing one.

### 3.2 Bucket assignment — the coordination mode

Bucket ownership is chosen by the **coordination mode** (`RelayConfig.coordination`, HLD §3.2 axis 2),
a **statically declared** option — `SINGLE` (default) or `LEASE`. It is orthogonal to *where* the relay
runs: `LEASE` is used both by a horizontally-scaled client with an embedded relay and by standalone
relay processes. A `BucketSource` abstracts the two so the `WorkerPool` is mode-agnostic:

```java
interface BucketSource {
    Set<Integer> ownedBuckets();          // this instance's currently-owned buckets
    default void heartbeat() {}            // renew/reconcile leases (no-op under SINGLE)
    default void release() {}              // release on shutdown (no-op under SINGLE)
    default OptionalInt uncoveredBuckets() { return OptionalInt.empty(); }  // bucket.uncovered (§4);
                                                                             // empty under SINGLE
}
```

- **`SINGLE` (single relay instance):** `BucketSource.embedded(B)` returns **all** `B` buckets; the
  `WorkerPool` splits them across its worker threads (`bucket % workerCount`). No table, no coordination,
  all-or-nothing coverage (process liveness). `heartbeat`/`release` are no-ops. **Correct only when
  exactly one relay instance runs against the outbox** — running several `SINGLE` instances does not
  corrupt data (ordering + single-claim are row-carried, §3.3) but makes every instance poll every
  bucket, so use `LEASE` instead whenever more than one instance runs.
- **`LEASE` (any number of instances):** `BucketLeaseManager` (a `BucketSource` backed by a
  `DataSource`) partitions the `B` buckets across live instances via the `tandem_bucket_lease` table.
  Each instance, on a heartbeat tick (`reclaimInterval`):
  1. **Register presence:** upsert its liveness into `tandem_relay_member`
     (`INSERT ... (owner, lease_until) VALUES (:me, now() + :lease) ON CONFLICT (owner) DO UPDATE SET lease_until = ...`),
     then **prune** expired members (`DELETE FROM tandem_relay_member WHERE lease_until < now() RETURNING owner`),
     logging the pruned owner id(s) at `WARNING` — the earliest point a survivor's heartbeat can tell a
     peer is gone, ahead of its buckets actually being reclaimed (step 4).
  2. **Renew** its owned buckets: `UPDATE tandem_bucket_lease SET lease_until = now() + :lease, updated_at = now() WHERE owner = :me;`
  3. **Compute fair share** `target = ceil(B / live_members)`, where `live_members` = `count(*)` of
     `tandem_relay_member` rows with `lease_until > now()` (includes self, just registered).
  4. **Reconcile:** if it owns more than `target`, **release** the excess
     (`UPDATE tandem_bucket_lease SET owner = NULL, lease_until = NULL WHERE bucket = ANY(:excess) AND owner = :me`);
     if fewer, **claim** free/expired buckets up to `target`:
     ```sql
     UPDATE tandem_bucket_lease
        SET owner = :me, lease_until = now() + :lease, updated_at = now()
      WHERE bucket IN ( SELECT bucket FROM tandem_bucket_lease
                         WHERE owner IS NULL OR lease_until < now()
                         ORDER BY bucket LIMIT :deficit
                         FOR UPDATE SKIP LOCKED );
     ```
  Within an instance, its owned buckets are still split across worker threads (`bucket % workerCount`).
  This decentralized greedy + lease converges to a fair, self-healing assignment with no central
  coordinator and no rebalance protocol. A dead instance's leases expire → its buckets are reclaimed;
  its presence row expires too and is pruned. On graceful shutdown an instance releases its buckets
  **and** deletes its presence row, so peers rebalance immediately rather than waiting for expiry.
  Ownership is queryable (the Admin API reads `tandem_bucket_lease` for relay status / `bucket.uncovered`).
  **Every actual ownership change logs at `INFO`** — a claim, an excess release, or a full release on
  shutdown — naming which buckets moved (`UPDATE ... RETURNING bucket`), not just a count; a single-instance
  startup claiming hundreds of buckets at once is logged as a count only (`buckets:` is added only up to
  20 entries) so one coordination event does not become one unreadable line. A heartbeat tick that changes
  nothing (`owned == target`) logs nothing — this is a low-frequency coordination-event log, not a
  per-cycle one (AGENTS.md logging §4). This is what lets an operator see, from the log alone, that a
  bucket the Admin API force-released (`RelayAdminService`, HLD-admin-api §3) was picked back up by a
  live instance on its next heartbeat. The `WARNING` presence-prune log (step 1) and the `INFO` claim log
  (step 4) together tell the causal story of a crash — peer died, buckets freed, buckets claimed — as two
  distinct, correlatable lines rather than a claim with no visible cause.

  > **Why presence is decoupled from ownership (the fair-share divisor counts `tandem_relay_member`,
  > not bucket owners).** If `live` were derived from bucket ownership, an instance that currently owns
  > **zero** buckets would have no `tandem_bucket_lease` row and be **invisible** to peers. An incumbent
  > holding all `B` buckets would then always compute `live = 1`, never release, while a newcomer's claim
  > finds every bucket under a valid, continuously-renewed lease and matches nothing — a **stable
  > scale-up starvation** (not a transient race; only the incumbent crashing/restarting breaks it). This
  > was surfaced by the S8 load test (LLD-benchmark §8.2). Counting **members** makes a zero-owned joiner
  > visible, so the incumbent sees `live = 2`, releases its excess, and the fleet rebalances to `B/2` each.
  > `SINGLE` is unaffected (no tables, no heartbeat). The transient during a rebalance — released-not-yet-
  > reclaimed buckets briefly free — is a short lag blip, never loss or reorder (row-carried, §3.3).

  **`LEASE` prerequisites (relay startup fail-fast, §3.5):**
  - The `tandem_bucket_lease` table exists and is **seeded with `B` rows**, and `tandem_relay_member`
    exists (baseline DDL, §1/§6). The relay verifies the lease-table row-count `= bucketCount` and probes
    the member table at startup, fail-fasting otherwise (a common misconfiguration is enabling `LEASE`
    against a DB where only `tandem_outbox` was applied).
  - A **unique `instanceId`** per instance (the lease `owner`, ≤ 64 chars). If unset it is derived as
    `host-pid-<rand>` (stable for the process lifetime); an accidental duplicate would let two instances
    share leases — still safe (row-carried exclusivity) but defeats partitioning, so uniqueness is a
    documented operator invariant.
  - **`bucketCount` identical across all instances** — it is baked into every row's `bucket` (B5) and
    into the lease table's seeded row set; a mismatch is an operator error.
  - **`bucketLease` duration** (the ownership lease, default 30s) is **independent** of `rowLease` (the
    per-row IN_FLIGHT lease, §3.5) — do not conflate them.

  > A brief membership-change window can leave two instances transiently believing they own a bucket.
  > This is **safe** — head-of-chain + `FOR UPDATE SKIP LOCKED` (§3.3) prevent concurrent processing of
  > the same aggregate; the worst case is a duplicate, absorbed by consumer dedup (q8-worker-model-decision §4.2).
  > The full reasoning — the slow/paused-then-woken relay ("slot-handoff split-brain") and why no bucket
  > **fencing token** is needed (exclusivity is *structural* by partitioning, not lock-carried) — is in
  > q8-worker-model-decision §4.2 (case B3) and E4.

  > **The DB is the only time authority — clock drift between relays does not matter.** Every lease
  > timestamp is both *stamped* and *compared* with the DB's `now()` — `lease_until = now() + :lease`
  > and `... < now()` above, `locked_until`/`next_attempt_at` likewise (§3.4/§3.5). A relay never
  > compares a lease against its own wall clock, so drift between relay hosts cannot make one believe it
  > still owns an expired bucket (or that a live peer's is free). **Invariant: never gate ownership or
  > expiry on the relay-local clock — all lease deadlines and comparisons must go through the DB `now()`.**
  > This holds for `next_attempt_at` too: the relay computes only the *relative* backoff and the store
  > anchors it (`markForRetry(claimed, error, retryDelay)` → `now() + retryDelay`), mirroring how `claimBatch`
  > passes `rowLease`. `RelayWorker` holds a `Clock` for one thing only, timestamping an ack for
  > `publish.latency`, and never computes a deadline from it.
  >
  > *Ages are measured on the DB clock too.* `created_at` is stamped by the DB, so the backlog's age
  > (`lag()` for `lag.age_seconds` and the Admin summary, the per-bucket age of `JdbcRelayQuery`) is
  > computed in SQL as `clock_timestamp() - min(created_at)`: `now()` is fixed at the start of the
  > transaction, so a read held up by a busy DB would leave out the time it waited. `lag()` returns `oldestSince` placed that far back
  > from the host's now, so `LagSnapshot.ageSecondsAt` against the host's clock reads the DB's age.
  > *Known limitation:* `publish.latency` subtracts the DB's `created_at` from the host's ack instant,
  > so a skew between the two hosts offsets every sample by the same amount ([HLD-monitoring.md](HLD-monitoring.md) §1).
  >
  > *Documented exception:* cleanup's retention cutoff (§3.7) **is** computed on the relay
  > (`clock.instant() - retention`, passed as an absolute `doneBefore`). It is deliberate and benign —
  > the window is days, so a drift of seconds only shifts when terminal rows are deleted, never what is
  > delivered. The tick cadence itself uses `scheduleWithFixedDelay` (a monotonic elapsed-time interval,
  > not wall clock), so drift does not affect it either.
  >
  > Assumes a single DB whose `now()` is coherent — a multi-primary / distributed clock would reopen this.

  > **Cleanup and lease-reclaim are NOT partitioned by this mechanism.** Both run globally on every
  > instance regardless of `coordination` mode — see §3.7 on multi-instance cleanup, which is redundant
  > by design and made concurrency-safe by `SKIP LOCKED`.

### 3.3 Poll & claim (`OutboxStore.claimBatch`) — Q9 tx1, Q11, E2

One statement, in its own short transaction: select the **heads of the aggregates' pending chains** in
the worker's buckets, extend them with a **run** of the rows that follow each in its chain, and mark
them all `IN_FLIGHT`. The head-of-chain predicate subsumes the poison gate and prevents backoff
leapfrog (E2).

The claim has **two forms**, with the same gate. The simple one takes the heads in `id` order, skipping the rows
behind a head that cannot move, and stops at the last one it needs. The other is for a partial outage, and takes the
heads from **two groups**: the rows put off because their destination had stopped (§3.4), which have a due time and no
failed attempt, and every other row, called fresh here (never put off, or waiting for a retry). The form with two
groups:

```sql
-- tx1 (claim): runs in its own short transaction, then COMMIT. Every group below has these conditions:
--   status = 0, bucket IN (:my_buckets), due, FOR UPDATE SKIP LOCKED, and is_head(o):
--     (SELECT e.aggregate_id FROM tandem_outbox e         -- the unfinished row just before o, in
--       WHERE e.status IN (0, 1, 3)                       -- (aggregate_id, id) order, is another
--         AND (e.aggregate_id, e.id) < (o.aggregate_id, o.id)      -- aggregate's, or there is none
--       ORDER BY e.aggregate_id DESC, e.id DESC LIMIT 1) IS DISTINCT FROM o.aggregate_id
WITH again AS (     -- rows put off, within their share
  ... WHERE next_attempt_at <= now() AND attempts = 0  ORDER BY next_attempt_at  LIMIT :put_off_share
),
near_rows AS (      -- the oldest fresh rows, heads or not: 3 x batch_size, at least 100
  ... WHERE next_attempt_at IS NULL OR attempts > 0    ORDER BY id  LIMIT :window
),
near AS (           -- the heads among them: only the first row of each aggregate is probed
  ... LIMIT :batch_size - count(again)
),
far AS (            -- past the window, only if it was full and gave too few heads
  ... AND id > (SELECT max(id) FROM near_rows)
      AND aggregate_id NOT IN (SELECT aggregate_id FROM near_rows)
      AND aggregate_id NOT IN (                          -- skip the rows behind a head that cannot move
        SELECT h.aggregate_id FROM (
          (SELECT aggregate_id, id FROM tandem_outbox
            WHERE status = 1 AND bucket IN (:my_buckets) LIMIT 2000)            -- IN_FLIGHT
          UNION ALL
          (SELECT aggregate_id, id FROM tandem_outbox WHERE status = 3 LIMIT 500)        -- FAILED
          UNION ALL
          (SELECT aggregate_id, id FROM tandem_outbox
            WHERE status = 0 AND next_attempt_at IS NOT NULL AND next_attempt_at > now()
              AND bucket IN (:my_buckets) LIMIT 4000)                           -- waiting
        ) h WHERE is_head(h))
  ORDER BY id LIMIT :what_is_left
),
fresh_runs AS (
  -- pos 0: near and far; pos 1 to :run - 1: the next unfinished rows after each of those heads
  -- in (aggregate_id, id) order, kept while every one so far is the head's aggregate, PENDING and due
  ... ORDER BY pos, head_id  LIMIT :batch_size - count(again)
),
more AS (           -- more rows put off, in the places nobody took
  SELECT id FROM (... AND id NOT IN (SELECT id FROM again)  ORDER BY next_attempt_at  LIMIT :batch_size)
  LIMIT :batch_size - count(again) - count(fresh_runs)
),
picked AS (again, fresh_runs and more)
UPDATE tandem_outbox o
   SET status = 1, locked_by = :me, locked_until = now() + :row_lease
  FROM picked p
 WHERE o.id = p.id
RETURNING o.*;                                          -- the claimed OutboxRecords
```
- **The two groups are used only while some row is put off.** The worker asks the database once a second, since the
  rows may have been put off by another worker, or before a restart, and a row it puts off itself counts at once. An
  answer out of date changes which rows a claim takes first, never the order within an aggregate. The simple form is
  the cheaper one because it reads no more than it needs, and under a backlog most claims want a few rows, the acks
  coming back a few at a time: with two groups at every claim, four workers draining 48 000 rows took 3.5 to 4.5 ms per
  cycle of 10 rows instead of 2.9 to 3.2. With the simple form a relay recovers from an outage of its own as fast as
  with a claim that has no groups at all: on the reference host of LLD-benchmark, 4 557 rows/s against 4 226 on average
  over six runs each, a difference within their spread.
- **The two groups run with JIT compilation off**, by `SET LOCAL jit = off` in the claim's own transaction. With many
  rows put off the planner's estimate passes `jit_above_cost` whatever the claim really costs, and PostgreSQL then
  compiles the statement at every execution: with about 325 000 rows waiting, a claim went from a few milliseconds to
  over 0.3 s. It is set for the transaction and never for the session, since the connection may be the
  application's.
- **The rows put off never take the places of the others.** They are the oldest rows, so in one group ordered by
  `id` they fill the claim as soon as they are due, only to be put off again if their destination is still stopped:
  after 13 minutes of the outage of LLD-benchmark §8.6 they were 96% of the rows claimed, and the healthy
  partition got 8 events/s out of 100. They have **one place in five** while fresh rows want the rest, and
  either group takes every place the other leaves free, in the same claim. The share is not configurable.
  - **The worker counts the share across claims**, carrying what a claim is too small to give: acks come back a few
    at a time, so most claims under load have fewer than five places, and rounding either way would leave one of
    the groups with nothing.
  - **A row waiting for its retry is fresh.** It is recognised by `attempts > 0`. Among the rows put off it would wait
    behind every one due before it, for as long as the outage lasts, and hold its aggregate, on a destination
    that may be answering. The rows that probe a stopped destination and fail are fresh for the same reason; they are few.
  - **A row put off is claimed without its run.** If its destination is still stopped the run would only be handed
    back. If it answers, the rows behind it are fresh, and the next claim takes them as a run.
  - **The places left are counted after the runs**, so `more` takes and locks exactly those, the rows due soonest
    first: a row just woken goes before one whose destination is still stopped. The planner cannot know how many
    places are left, so an inner limit gives it a bound. Without that a worker with few of the buckets sorts all its
    rows put off: with 200 000 of them due, a claim of 20 by a worker with 8 buckets of 256 took 66 ms, against 2.
  - **Order within an aggregate does not depend on the groups**: every row claimed passes the same head gate.
  - **Rejected:** *workers of their own for the rows put off*, two workers on one bucket for what a share does in one;
    *a share that shrinks while the rows keep being put off*, which saves some of their claims but is one more
    behaviour to tune, and delays the discovery of a recovery when no fresh row probes the destination.
- **`idx_tandem_outbox_fresh (id) WHERE status = 0 AND (next_attempt_at IS NULL OR attempts > 0)` (v8)** holds the fresh
  rows in `id` order, so the claim reaches them without crossing the rows put off. Without it the claim crosses them
  all, or sorts. An `INCLUDE (bucket)` does not help: a locking scan reads the row anyway.
- `FOR UPDATE SKIP LOCKED` guards the brief membership-change window (§3.2).
- **Which index drives the scan depends on how far behind the outbox is**, and the `ORDER BY o.id` is
  what decides it. `idx_tandem_outbox_dispatch (bucket, id) WHERE status=0` can seek straight to the
  owned buckets but yields rows in bucket-major order, so satisfying the sort from it costs a `Sort`;
  the optimiser therefore prefers an access path already in `id` order (§7.4 records the same
  preference from the MySQL side). With only the v1 indexes that path is the primary key, which also
  visits `DONE` rows, and a busy outbox holds far more of those than pending ones. Under a backlog the
  claim then spends its time crossing delivered rows: measured at 877 ms discarding 84 195 rows on an
  outbox recovering from an outage. `idx_tandem_outbox_pending_id (id) WHERE status = 0` (v5) is that
  same `id` order over pending rows only, so the optimiser keeps the sort-free path and stops paying
  for the delivered ones: 15 ms discarding 404 rows on the same table.
- **The head gate looks backwards**, and both of its probes go through
  `idx_tandem_outbox_aggregate (aggregate_id, id) WHERE status IN (0,1,3)`. A descending scan from
  `(o.aggregate_id, o.id)` finds the unfinished row just before `o`: for a row behind its head that is the
  previous row of its chain, one entry away. A `NOT EXISTS` gate would instead scan the aggregate's range
  upwards from its first entry, through every entry of a `DONE` row vacuum has not removed yet, once per
  `PENDING` row: on a hot aggregate that is the claim's cost. The gate and the run's probe are written as
  row comparisons on `(aggregate_id, id)` so that only that index can serve them; with statistics taken
  before an aggregate turned hot, a plain equality let the planner pick the unique `(aggregate_id, seq)`
  index and a sort, reading the whole aggregate once per probe.
- **The claim skips the rows behind a head that cannot move before it probes them**, in the form with two groups past
  the window of the oldest fresh rows. The gate costs one index probe per `PENDING` row it rejects. When few heads are claimable the claim never fills its limit,
  so it would probe every row waiting behind a blocked aggregate, at every cycle. The `NOT IN` list names
  the aggregates whose head is `IN_FLIGHT`, `FAILED` or waiting for its next attempt; PostgreSQL builds it
  once per claim as a hash table. Measured on PostgreSQL 16, one claim of 100 rows of the simple form:

  | Outbox | Gate alone | With the list |
  |---|---|---|
  | 60 000 rows behind 1 400 waiting heads, 100 claimable | 560 ms, 183 000 buffers | 55 ms, 12 000 buffers |
  | 60 000 rows behind 70 heads `IN_FLIGHT` / `FAILED` | 518 ms / 504 ms | 36 ms / 39 ms |
  | 60 000 rows of 5 000 aggregates, nothing blocked | 10 ms | 10 ms |
  | 500 rows of 500 aggregates | 11 ms | 11 ms |
  | 500 rows, and 49 500 other aggregates `FAILED` | 12 ms | 19 ms |

  - **With two groups the list is built only when the window is full and gives too few heads.** Building it costs up
    to 6 500 probes, and it skips nothing when the waiting aggregates have one row each. The aggregates seen in the
    window are skipped after it too: a later row of theirs is behind the one seen. Measured on PostgreSQL 16, one
    claim of 100 rows with a quarter of the buckets, median of 21:

    | Outbox | Simple form | Two groups |
    |---|---|---|
    | 200 000 rows put off, 20 000 of them due, 1 000 new | 47 ms, no new event among the 100 | 7 ms, 80 new events |
    | 60 000 rows behind 70 waiting heads, 1 000 new | 24 ms | 28 ms |
    | 60 000 rows behind 1 400 waiting heads, 1 000 new | 43 ms | 52 ms |
    | 100 000 new, nothing blocked | 6.0 ms | 7.4 ms |

  - **It is an optimisation; the gate still decides.** The list may be incomplete (its limits, a head that
    changed since), and a row it misses is simply probed. The limits also keep the planner's estimate of
    the list small enough for a hash table under the default `work_mem`; beyond them the cost goes back
    towards that of the gate alone (measured with a limit of 2 000 and 7 000 waiting heads: 417 ms against
    535 ms). The `FAILED` part has no bucket condition, because its index does not hold the bucket: its 500
    entries are shared by all the workers.
  - **Only the head of a chain puts its aggregate on the list.** An operator may replay a `DONE` row that
    precedes a `FAILED` one of its aggregate. The replayed row is then the head and must be claimed; a list
    of every aggregate holding a `FAILED` row would keep it `PENDING` for ever.
  - **The cost still grows with the backlog**, at about a tenth of the slope: the scan crosses the skipped
    rows, it only stops probing them.
  - **Rejected:** *a join on the lowest blocked `id` per aggregate* gives the same rows, but the planner can
    turn it into a nested loop (measured: 3 s for one claim); *a list without the waiting heads*, which
    needs no index, leaves the claim at its full cost for as long as the aggregates back off.
- **The `ORDER BY o.id` is load-bearing and must not be relaxed to help the index choice.** Ids grow
  with time, so an aggregate's oldest row has its lowest id, and that is precisely the row the
  head-of-chain gate admits: `id` order meets the heads first. Ordering by `(bucket, id)` instead was
  measured on the same outbox and is worse, not better (105 ms against 37 ms), because a bucket-major
  walk works through rows the gate then rejects.
- **Each head is a _distinct_ aggregate**: the gate excludes any aggregate that has an earlier
  unfinished row, so a claim holds up to `batch_size` rows of distinct aggregates' runs. The runs are
  independent and are dispatched with **overlapping in-flight sends** in §3.4; `batch_size` is therefore
  the per-shard concurrency window, not just a fetch size.
- **A run is a prefix of the chain, never a gap.** It takes the rows after the head in `id` order while
  they are `PENDING` and due, and stops at the first that is not (`IN_FLIGHT`, `FAILED`, or backing off).
  The chain is the aggregate's unfinished rows, the same rows the head gate reads, so a run never skips a
  row the gate would wait for. The rows after a head need no lock of their own: no other claim can take
  them while their head is `PENDING` or `IN_FLIGHT`, and the `UPDATE` locks them. `picked` fills the
  capacity breadth first (every head, then every run's second row, and so on), so a hot aggregate's run
  never crowds the other aggregates' heads out of a claim.
- **The run length is 16 rows, head included** (`RelayConfig.maxRowsPerAggregate`, Spring key
  `tandem.relay.max-rows-per-aggregate`, §6; a length of 1 claims the heads alone). It is **headroom for recovery, not the usual
  claim size**: while the relay keeps up, a claim takes about two rows of a busy aggregate whatever the
  length, because only the rows written since the previous cycle are there. The length matters once a
  hot aggregate's chain has grown (a broker that stalled, a cycle that ran slow): the claim's cost
  grows with the chain, so below some length one slow cycle lets the chain grow faster than a cycle
  drains it, and the relay cannot catch up while the writes go on. Measured with 8 workers and one
  aggregate taking 80% of 400 events/s (about 320 rows/s on that aggregate,
  [benchmark results](benchmark-results/2026-11-15-hot-aggregate-cycle/README.md)):
  - a length of 1 delivers the hot aggregate at 5 to 6 rows/s and never catches up;
  - lengths of 4, 8 and 10 fall 11 000 to 23 000 rows behind during the load, and catch a 20 s
    backlog up only once the writes stop;
  - 16 holds the load (hot p50 6 ms, p99 22 to 25 ms) and catches a 20 s backlog up in 18 to 22 s
    while the writes go on;
  - 24 and 32 hold the load exactly as 16 does and catch the same backlog up faster (12 to 13 s and
    10 s), but cost more while another session holds a snapshot open (mean latency over a 45 s hold of
    94 ms at 16, 113 ms at 24, 131 ms at 32: every row of a run is one more probe that steps over the
    row versions the snapshot keeps alive), and each extra row raises the crash duplicate bound below.

  Without a hot aggregate the length makes no difference (400 events/s spread over many aggregates:
  the same latency and claim cost at every length from 4 to 32). 16 is the shortest length measured that holds the hot
  load on that setup, and lengths between 10 and 16 were not measured. **It is a default sized on one
  setup, not a property of the design.** A run's rows are sent one after another, so one aggregate drains
  at about `length / (claim time + length × send time)` rows/s: the threshold rises with the hot
  aggregate's write rate, with the claim's cost (the database's speed, the chain's length, snapshots held
  open) and with the broker's acknowledgement time. A faster hot aggregate, a slower database or a slower
  broker may need a longer run; nothing here measured how much.
- **The price of a run is the crash duplicate bound.** A run's rows are sent one after another, and the
  acknowledged ones are marked `DONE` with the next cycle (§3.4.1). A relay that dies in between leaves
  them `IN_FLIGHT`, and the lease reclaim (§3.5) sends them again: **up to `maxRowsPerAggregate` rows per
  aggregate** (16 by default) are delivered twice after a crash, where a claim of heads alone would
  repeat at most one. Duplicates, never
  a loss or a reorder: the reclaimed rows go out again in their chain's order.
- **Commit immediately** — the row lock is held only for this short tx; exclusivity during publish is
  carried by `status = IN_FLIGHT` + the `locked_until` lease, **not** an open transaction (Q9).
- **Reading a claimed row must not fail on what another writer stored.** The claim has already marked
  the whole batch `IN_FLIGHT` when the rows are read back, so one row the mapper rejects loses the batch:
  every aggregate in it waits for the lease reclaim, and each reclaim counts as an attempt. The `headers`
  reader is therefore tolerant (HLD §1.4, [HLD-api-stability.md](HLD-api-stability.md) §7): a `null` value reads as an absent header, and any other non-string
  scalar is kept as its literal text.

### 3.4 Publish & mark (Q9 tx2, Q10/E6) — driven by the relay loop

Because the claim (§3.3) starts every aggregate's rows at its **head** and takes at most one run per
aggregate, a batch is a set of **independent runs of distinct aggregates**. The relay **dispatches the
runs with overlapping in-flight sends**, each run's rows one after another (below), on the single async producer (`dispatch` returns a future,
LLD-kafka §2), up to `batch_size` in flight. It does **not** publish one row at a time:

```
acked = concurrent collector
for row in batch:                              # distinct aggregates → independent
    dispatcher.dispatch(row)                   # async; future completes on ack (LLD-kafka §2)
        .whenComplete((ok, err) -> {
            if err == null: acked.add(row)                    # success → DONE (batched, §3.4.1)
                            metrics.recordPublishLatency(now() - row.createdAt())   # §4, HLD-monitoring §1
            else:           store.markForRetryOrFailed(row, err)   # §3.4.2; this aggregate stops
            freeInFlightSlot()                                 # lets the loop claim more (§3.1)
        })
# flush periodically (every N ids / few ms), not once per row:
store.markDoneBatch(drain(acked))              # tx2
```

The latency sample is taken **on the completion handler, at the ack instant** — `RelayWorker` carries
a `Clock` for exactly this (and nothing else: retry backoff still stays relative, anchored on the DB
clock, §3.2/§3.6, never on this one). `now()` is the *relay's* clock, `row.createdAt()` is the
*database's*, so the reading also carries a `created_at`-at-`INSERT`-not-`COMMIT` bias and a DB/relay
clock-skew offset — both documented as caveats on the port method, not hidden (§4).

Per-aggregate ordering and the poison gate hold **structurally**, not via an inner await-loop:

- **One row in flight per aggregate.** A claim holds at most one run per aggregate, and the run's rows
  are sent one at a time: the next is sent only once the previous one was acknowledged, from the
  completion's ack, never in parallel. A row after the run only *becomes* claimable once every row of
  the run has left `IN_FLIGHT`. So `seq(N+1)` is never sent before `seq(N)`'s ack (E6), and no
  per-record await is needed in the relay. A run whose send fails stops there: the failed row goes to
  retry or `FAILED` (§3.4.2) and the run's rows not yet sent go back to `PENDING` as they were claimed,
  without an attempt, fenced to their lease.
- **Stop on failure (E2/Q10).** A failed row goes to retry/`FAILED` (§3.4.2) and stays non-DONE, so
  the aggregate's later rows remain blocked by the head-of-chain predicate next cycle — the aggregate
  stops with no explicit `break`, and the worker keeps its bucket ownership throughout.

**A partition that stops answering must not hold the others (since 1.1).** Buckets and Kafka partitions are
unrelated hashes of the same id, so every worker carries rows for every partition. A send to a broker that
does not answer lasts until `delivery.timeout.ms`: if such sends kept their slots, `batchSize` of them would
stop the worker for that long, healthy partitions included. Two rules prevent it, both fixed, with no
setting:

1. **A send that has waited more than 1 s gives its slot back.** The worker computes its capacity as
   `batchSize` minus the rows of the runs still within that second. The row stays `IN_FLIGHT` under its
   lease and its outcome is handled as any other: only the accounting changes. If the run had rows not yet
   sent, they go back to `PENDING` at that moment, without an attempt (with a `JdbcOutboxStore`), so a slow
   run is one row. The rows of the run already acknowledged are marked `DONE` at once, without waiting for
   the slow one. A run whose next row has waited that long for the thread that sends it ends in the same way. The worker never holds more than `5 × batchSize` rows `IN_FLIGHT` in all (500 by
   default), which bounds the memory. An acknowledgement normally takes milliseconds, so a healthy relay
   never reaches the second.
2. **Rows for a stopped destination are put off instead of sent.** Before it sends the first row of a run
   the worker asks the dispatcher whether that row's destination has stopped answering
   (`OutboxDispatcher.stopped`, LLD-core §2.3; how `KafkaRelay` knows, LLD-kafka §2.1). If it has, the
   row goes back to `PENDING` with a `next_attempt_at` in the future (§3.6), **without counting an
   attempt**, and the rest of its run as it was claimed. The write is fenced to the claim's lease like every
   way out of `IN_FLIGHT`. A dispatcher that throws when asked counts as one that cannot tell: a `WARN`, and the
   row is sent.

The first rule covers the time before a stop is detected, and dispatchers that cannot tell. Alone it is not
enough: with a new aggregate id for every event, which is common, new rows for the stopped partitions reach
the ceiling within seconds. The second needs the first, because the rows already sent when the broker stops
would otherwise fill the slots until they expire.

Measured with 8 partitions, 7 of them on a frozen broker, 100 events/s per partition, 4 workers and the
defaults (one to three runs per case, one developer machine; PostgreSQL and Kafka in containers):

| Healthy partition while the others are blocked | Without the rules | With the rules and the §3.3 list |
|---|---|---|
| 200 aggregates per partition, 40 s | 0 events/s, delays up to 40 s | 100 events/s, max 0.7 s |
| 10 aggregates per partition, 60 s | 100 events/s for 30 s, then 0 | 100 events/s, max 0.5 s |
| a new aggregate per event, 40 s | 0 events/s | 97 to 102 events/s, max 0.7 s |
| 200 aggregates, 30 KB payloads, 40 s | 0 events/s | 80 to 115 events/s, max 0.9 s |
| PostgreSQL CPU during the block (200 aggregates) | 0.25 cores, with nothing delivered | 3.0 cores |
| Relay process CPU during the block (200 aggregates) | 0.27 cores | 0.56 cores |
| Memory, relay heap peak / PostgreSQL (200 aggregates) | 100 MB / 238 MB | 45 MB / 281 MB |
| Most rows `IN_FLIGHT` (200 aggregates) | 400 | 442 |

No event was delivered out of order in any run, and duplicates at the recovery stayed between 15 and 41
either way. With the rules, every event written was delivered once the backlog had drained. With nothing
blocked, the first rule and the §3.3 list left latency and CPU as they were (p50 about 55 ms, PostgreSQL
0.6 cores).

- **PostgreSQL works harder during a block.** The workers keep claiming, and each claim still crosses the
  blocked backlog (§3.3), so the CPU grows with the length of the outage, up to about one core per worker.
  With 30 KB payloads it reached 4.2 cores. A database shared with the application feels it.
- **Order.** A row put off was never sent, and it stays the unfinished head of its chain, so nothing behind
  it is claimable. A slow row is still `IN_FLIGHT`, with the same effect.
- **No loss.** Both ways out leave the row `PENDING` or `IN_FLIGHT`; a crash is recovered by the lease as
  before.
- **Duplicates.** The bound per aggregate does not change (§3.3), and is one row for a slow run. Over a
  whole worker, a crash can repeat up to `5 × batchSize` rows instead of `batchSize`.
- **A full producer buffer.** A send still blocks the worker's thread for up to `max.block.ms` when
  `buffer.memory` is full. The second rule is what keeps it from filling: a stopped partition receives no
  new sends. Without it (a dispatcher that cannot tell) rows of tens of KB can fill the default 32 MB
  before the ceiling is reached, and the healthy partitions wait as they do without either rule.
- **Other stores.** The first rule applies to any store. The second needs a row to be put off, so only
  a `JdbcOutboxStore` has it; with any other store every claimed row is sent.
- **Several relays, old and new.** Each relay judges by its own producer; nothing is shared or stored. An
  older relay on the same database reads a row put off as one waiting for its retry, and honours it.

**Rejected:** *a delay with a low cap (10 s) in place of the wake at the recovery (§3.6)*, since with a new
aggregate id for every event all the waiting rows would be claimed and put off again every few seconds, for as
long as the outage lasts; *a limit of rows per partition in the claim*, since the database does not know a row's
partition; *the ceiling alone, with a retried row claimed without its run*, which holds the first two cases
of the table but stops within 5 s on the third and fails the fourth; *a shorter `delivery.timeout.ms`*,
which would fail sends during an ordinary leader election.

**3.4.1 `markDoneBatch` (Q9 tx2 — acked rows across aggregates):**
```sql
UPDATE tandem_outbox o SET status = 2, locked_by = NULL, locked_until = NULL   -- DONE
  FROM unnest(:ids, :claimed_leases) AS acked(id, lease)
 WHERE o.id = acked.id AND o.locked_until = acked.lease;
```
The batch accumulates **acked rows across different aggregates** (mark-DONE is order-independent), so
batching is safe and cuts DB round-trips at high rates. A crash before the flush re-publishes those
rows (duplicate, dedup'd) — never a reorder.

**The mark `DONE` and the claim are one cycle and one transaction** (`RelayWorker.cycle`,
`JdbcOutboxStore.markDoneAndClaim`). Each cycle of the worker first marks `DONE` the rows acknowledged
since the previous one, then claims (§3.3), as two statements of one transaction that commits once. Under
READ COMMITTED each statement takes a new snapshot that sees the transaction's own earlier writes, so the
claim already finds the next row of every aggregate the first statement just completed: a busy
aggregate's next row is claimed, and its send started, in the cycle that writes its predecessor's ack.
Two statements, not one: a data-modifying CTE's claim would read the snapshot taken before the update and
miss those rows. If either statement fails the transaction rolls back whole, nothing is marked and
nothing is claimed, and the worker keeps its acks for the next cycle. A cycle with nothing acknowledged
is the claim alone, and one with acks claims even when the draining ramp (§3.1) would skip the claim,
since the ack is what freed its aggregate's next row. A run that ends wakes its worker (§3.1), so that
cycle follows the ack within milliseconds. The ordering check (§3.9) runs after the transaction commits.
The stopping worker's last write (§3.1) marks `DONE` without claiming.
A flush whose write fails (a brief database outage) does not drop the outcomes: the worker keeps the
batch and writes it again, with newer acks, on its next cycle. The fence below makes that safe: if the
row was reclaimed meanwhile, the late write updates nothing. Failures (§3.4.2) are kept and retried
the same way.

Each ack is **fenced to its attempt** like the failures below (§3.4.2): it completes the row only while
the row still carries the lease that attempt's claim stamped. A late ack reports a delivery that came
before whatever happened to the row since, so it cannot stand for it. Unfenced, it would complete a row
that another worker took over and may still be publishing, freeing the aggregate's next event to go
out before that publish lands; or it would cancel a replay an operator requested after the delivery.
The cost is narrow: an ack arriving after the reclaim, while the row is still `PENDING`, is dropped, so
the row is published once more, in order, which consumer dedup already absorbs.

**3.4.2 `markForRetry` / `markFailed` / `markDiscarded`, and `release`:**
```sql
-- retry (attempts < max): back to PENDING with backoff
UPDATE tandem_outbox
   SET status = 0, attempts = attempts + 1, last_error = :err,
       next_attempt_at = now() + :backoff, locked_by = NULL, locked_until = NULL
 WHERE id = :id AND locked_until = :claimed_lease;
-- exhausted: FAILED (blocks the aggregate via head-of-chain until replay/discard)
UPDATE tandem_outbox
   SET status = 3, attempts = attempts + 1, last_error = :err, locked_by = NULL, locked_until = NULL
 WHERE id = :id AND locked_until = :claimed_lease;
-- given up (since 1.1): DISCARDED, which head-of-chain skips, so the aggregate goes on
UPDATE tandem_outbox
   SET status = 4, attempts = attempts + 1, last_error = :err, discard_reason = :reason,
       locked_by = NULL, locked_until = NULL
 WHERE id = :id AND locked_until = :claimed_lease;
-- release (since 1.1 on the port): no outcome, the rows are PENDING again as they were claimed
UPDATE tandem_outbox o
   SET status = 0, locked_by = NULL, locked_until = NULL
  FROM unnest(:ids, :claimed_leases) AS unsent(id, lease)
 WHERE o.id = unsent.id AND o.locked_until = unsent.lease;
```
`markDiscarded` returns whether it wrote the row and `release` how many it wrote, so the caller can tell a lost
lease. The relay calls `release` for the rows of a run it never sent (§3.4), and for a failed row a stop leaves
unjudged.

**Which outcome a failure gets.** A retriable one with attempts left is a retry. Past that the row becomes `FAILED`,
unless `WorkerPool.Builder.failureHandler` was given a handler (since 1.1): it is then asked, and `markDiscarded`
follows its answer to discard, if the guard of the instance admits one more. The answer is kept until it is written,
so a write the database refuses repeats neither the handler nor the guard. The flow, the guard and the stop are in
[LLD-failure-handler.md](LLD-failure-handler.md) §3 to §5.

**All are fenced to the attempt that holds the row**, like the ack (§3.4.1). The port takes the record the claim
returned, and the update applies only while the row still carries that claim's lease (`locked_until`). A worker stalled
between the broker's answer and this write can find its lease reclaimed (§3.5) and the row claimed again,
and perhaps delivered, by another worker; its outcome then belongs to a superseded attempt and updates
nothing. Unfenced, it would reverse the newer attempt: back to `PENDING`, the row would be republished
behind the aggregate's later events; to `FAILED`, it would block a chain that is in fact delivered; to
`DISCARDED`, it would report as given up an event that was delivered.

The lease is the token because it identifies one claim: each claim stamps it from the DB's `now()`, and
every way out of `IN_FLIGHT` (done, retry, failure, discard, release, reclaim) clears it. `attempts` would not
do: a replay resets it to 0 ([HLD-seq.md](HLD-seq.md) §6.2), so a claim after a replay can carry the count of a much older one.

**A NUL character in the error or the discard reason is stored as U+FFFD.** PostgreSQL text cannot hold one,
so the write would be refused at every attempt, the row would stay `IN_FLIGHT` until its lease runs out, and the worker's later
failures would wait behind it. An error carries one when it quotes a payload that does. An operator's discard
reason (`JdbcDiscardService`) is treated the same way.

The classification *retriable vs non-retriable* of the dispatch error is a `tandem-kafka` concern (Q17);
`tandem-jdbc` just records the outcome.

### 3.5 Lease reclaim (`reclaimExpiredLeases`) — failover

A periodic job (every ~5 s) resets `IN_FLIGHT` rows whose lease expired (worker crash) and
**counts the reclaim as an attempt** so a row that repeatedly kills its worker cannot loop forever:
```sql
UPDATE tandem_outbox
   SET attempts = attempts + 1,
       last_error = 'lease expired (worker crash or stall) before ack',
       status = CASE WHEN attempts + 1 >= :max_attempts THEN 3   -- FAILED (quarantine)
                     ELSE 0 END,                                  -- else back to PENDING
       locked_by = NULL, locked_until = NULL
 WHERE status = 1 AND locked_until < now();
```
This runs every `reclaimInterval` (~5s) on every instance, so it is backed by the partial index
`idx_tandem_outbox_inflight (locked_until) WHERE status = 1` — tiny (IN_FLIGHT rows are few and
transient) so the reclaim scans expired leases, not the whole table once `DONE` rows accumulate between
cleanup passes.

The reclaimed rows are re-polled (duplicate-safe). **Why increment `attempts`:** a dispatch failure
already bumps `attempts` (§3.4.2), but a worker that dies *before* the send completes (e.g. OOM on a
pathological row) leaves the row `IN_FLIGHT` without ever recording a failure. Counting each reclaim
as an attempt routes such a **crash-poison** row to `FAILED` at `maxAttempts` instead of looping
indefinitely. This is safe because the hard invariant `rowLease > delivery.timeout.ms` (below) means a
lease cannot expire while a send is merely *slow* — an expired lease genuinely indicates a dead/stalled
worker, not a healthy in-flight publish.

**Lease vs producer timeout — a hard invariant.** A row stays `IN_FLIGHT` for the whole publish, so its
lease must outlast the producer's own retry window; otherwise the reclaim resets a row whose send is
still in progress and another worker re-publishes it (duplicates). With the async model an aggregate has
exactly **one row in flight**, so its max publish time is the producer's `delivery.timeout.ms`, plus the
time the send may block before that timeout starts (the send budget, below). Hence:

```
rowLease > delivery.timeout.ms        (defaults 60 s > 30 s; recommended rowLease ≥ 2 × delivery.timeout.ms)
```

**Fail-fast at relay startup (enforced, not just documented).** Before the WorkerPool starts, the relay
reads the effective producer `delivery.timeout.ms` and validates the invariant. If
`rowLease ≤ delivery.timeout.ms` it **aborts startup**, and **all three diagnostics carry the formula and
the offending values** (consistent with the producer-config fail-fast, LLD-kafka §1). One canonical
message string is reused verbatim by the exception and the log:

> Unsafe relay config: rowLease (={rowLeaseMs} ms) must be > Kafka producer delivery.timeout.ms
> (={deliveryTimeoutMs} ms). When rowLease ≤ delivery.timeout.ms, a row's lease can expire while its
> publish is still in progress, so lease-reclaim resets it to PENDING and another worker re-publishes it
> → duplicate events. Required: **rowLease > delivery.timeout.ms** (recommended rowLease ≥ 2 ×
> delivery.timeout.ms = {recommendedMinRowLeaseMs} ms). Fix: raise `tandem.relay.row-lease` above
> delivery.timeout.ms, or lower the producer `delivery.timeout.ms` below rowLease.

- **Exception** — `TandemConfigurationException` with the canonical message above (placeholders filled).
- **Log** — one `ERROR` line with the same text, plus structured fields `rowLeaseMs`,
  `deliveryTimeoutMs`, `recommendedMinRowLeaseMs` (= `2 × deliveryTimeoutMs`) so it is greppable/alertable.
- **Metric** — `metrics.recordConfigInvalid("row_lease_not_above_delivery_timeout")` (→ gauge
  `tandem.relay.config.invalid{check="row_lease_not_above_delivery_timeout"} = 1`), emitted **before** the
  throw. It is best-effort because startup aborts (push registries capture it; a scrape registry may miss
  it) — the exception and log are authoritative; the metric's documented meaning is the same
  `rowLease > delivery.timeout.ms` rule ([HLD-monitoring.md](HLD-monitoring.md) §1).

**The send budget.** A batch's rows share their claim's lease, and they do not all go out at once: a run
sends each row after the previous ack, and a `dispatch` call may hold the worker thread, with every other
run of the batch behind it (a Kafka producer waits for metadata or buffer room up to `max.block.ms`,
before `delivery.timeout.ms` starts). So the worker sends a row only within

```
sendBudget = rowLease − maxBlock − deliveryTimeout        (defaults 60 s − 10 s − 30 s = 20 s from the claim)
```

with `maxBlock` reported by the dispatcher (`OutboxDispatcher.maxBlockMillis()`, LLD-kafka §1; none for a
dispatcher that does not block). Rows past the budget go back to `PENDING` unsent, with no attempt
counted, instead of going out under a lease that may have expired: sent then, they would be duplicates,
and could land after newer events of their aggregate if another worker took the bucket over meanwhile.

- **The first row of the batch that is not put off (§3.4) always goes out**, wherever it stands. Otherwise a
  budget shorter than the claim itself would leave the worker claiming and releasing the same rows for ever.
- **Giving a slot back does not touch the lease.** A slow row was sent once, inside its budget, and settles
  within `delivery.timeout.ms`, so `rowLease > delivery.timeout.ms` covers it as any other row.
- **The budget applies with a `JdbcOutboxStore`**; with any other store every claimed row is sent.
- **A lease with no room for `maxBlock`** (`rowLease ≤ maxBlock + deliveryTimeout`) is a `WARN` at start,
  not a refusal: 1.0 accepted it, and it is unsafe only while the broker makes a send wait. The budget is
  then `rowLease − deliveryTimeout`, which keeps the relay delivering.

### 3.6 Backoff (`BackoffStrategy`) — Q13

Default: **exponential with full jitter**, `delay = random(0, min(cap, base * 2^attempts))`, `base = 1 s`,
`cap` large (e.g. 5 min), `maxAttempts = 10`. Pluggable. Computed in Java; `next_attempt_at = now() +
delay` uses the **DB clock** consistently.

**A row put off because its destination has stopped (§3.4)** waits a random time between half and the whole
of how long the destination has been stopped, at least 1 s and at most the 5 min cap above. It is not a
failed attempt: `attempts` and `last_error` stay as they were, so an outage uses up the attempts of the rows
that probe the destination, not those of every blocked aggregate. The delay grows with the outage so that
each waiting row costs a claim and a write only a few times over it, however long it lasts.

**The delay ends early when the row's destination answers again.** Each worker remembers, by destination, the
rows it has put off, and asks the dispatcher at every cycle whether each of those destinations is still stopped
(`OutboxDispatcher.isStopped`). Once one is not, the worker moves `next_attempt_at` of its rows back by a day:

- **A day back, not `NULL` and not `now()`.** With `NULL` the rows woken would be fresh rows, older than all the
  others, and a partition that comes and goes would take the places of the healthy ones (§3.3). At `now()` they would
  wait behind every row already due whose destination is still stopped. A day back they are first among the rows put
  off, in the order they had.

- **Only the rows of that destination.** Those of one still stopped are not touched, so a partition that keeps
  stopping and coming back costs in proportion to its own rows, whatever the number waiting for the others.
- **Only on an answer.** A probe that fails does not end the stop (LLD-kafka §2.1), so a destination that stays down
  wakes nothing, however many times it is tried.
- **In chunks of 2 000**, soonest due first, one per cycle, asking again before each. Destinations that are back take
  turns, so a long backlog does not hold up the few rows of another. A destination that fails again
  meanwhile keeps the rest of its rows waiting. One that goes silent is noticed only after a second, by when all of
  them may be awake: each then costs one more claim and one more write.
- **Fenced to the wait.** The write that puts a row off returns its `next_attempt_at`, and the wake applies only
  to a row still `PENDING` with that value. A row claimed since, waiting for a retry, replayed or discarded is left
  alone, whichever worker owns its bucket by then. The rows are locked in `id` order with `SKIP LOCKED`: one that
  another transaction holds keeps its delay.
- **A row is forgotten once its delay has passed**: it can be claimed without a wake. Checked at every cycle, by the
  database's time that came with the last rows put off plus the time elapsed since on the worker's monotonic clock,
  so it also holds for a worker that puts nothing more off. A row claimed again, discarded, or in a bucket that has
  moved to another instance therefore stays in memory for 5 minutes at most, and nothing has to look it up at each
  claim. The estimate decides only what is remembered, never when a row is due.
- **At most 50 000 rows per worker are remembered**, a few MB. One more takes the place of the row due soonest
  among those of the destination with the most, so destinations that stay down do not push out the few rows of one
  that comes and goes. A row forgotten this way waits out its delay, and so does one whose worker's process has
  ended: 5 minutes at most.
- **A failure wakes nothing and loses nothing.** Rows whose wake failed on the database stay in memory for the next
  cycle. A dispatcher that throws when asked counts as still stopped, with a `WARN`; that destination is asked about
  again only after a second, since the cycle can run hundreds of times a second.

Measured with 8 partitions at 800 events/s and a new aggregate per event, over 10 minutes with four partitions
silent and three silent for 3 s out of every 5 (one run without the wake, two with it), with a claim that took the
oldest due rows in one group:

| | No wake | Wake by destination |
|---|---|---|
| Healthy partition, first 7.5 minutes | 98 to 100 events/s, max 1.6 s | 99 to 100 events/s, max 1.4 s (but see below) |
| Partitions that come and go, max delay in that time | 12.7 s | 3.5 s |
| Backlog drained after the recovery | about 300 s | about 60 s |
| CPU during the outage, PostgreSQL / relay process | 4.2 / 0.24 cores | 4.1 / 0.23 cores |
| Memory peak, PostgreSQL / heap, probe included | 1 503 / 259 MB | 1 527 / 250 MB |

In one of the two runs with the wake every partition slowed down together for about a minute, 6.5 minutes in: the
healthy one fell to 77 events/s, up to 9.7 s late (12.1 s for those that come and go), then caught up. The cause is not
known. It did not happen in the other run, where no wake was seen to take more than 3 ms; on an idle database, waking
2 000 rows out of 150 000 took 0.17 s at most.

**A large backlog does not hold back the healthy partitions**, because the claim keeps the rows put off to their share
and does not cross them (§3.3). The benchmark's scenario of the same outage (LLD-benchmark §8.6), four workers and
64-byte payloads. One hour on the reference host (2 vCPU) at 200 events/s, 25 of them to the healthy partition:

| | One group | Two groups |
|---|---|---|
| Healthy partition, lowest rate in 10 s and longest delay | 0 events/s, 639 s | 24.5 events/s, 0.6 s |
| Partitions that come and go, longest delay | 2 480 s | 3.5 s |
| Rows waiting at the end of the outage | 598 460 | 357 847 |
| Drain | 227 s | 155 s |
| CPU during the outage, PostgreSQL / relay process | 1.80 / 0.09 cores | 1.43 / 0.17 cores |
| Memory peak, PostgreSQL / heap, probe included | 610 / 524 MB | 545 / 550 MB |

With one group the healthy partition delivered nothing for about 29 minutes. With two, nothing was lost, out of order
or quarantined, and 4 events were delivered twice. The first 35 s of the drain went at about 250 events/s, while the
wake moved the rows put off 2 000 at a time, then at about 2 800.

On a developer machine at 800 events/s, 5 minutes of outage: the healthy partition kept at least 96 of its 100 events/s,
at most 0.6 s late, and 117 130 rows drained in 16.4 s (PostgreSQL 4.0 cores and 328 MB, relay process 0.65 cores and
285 MB). With one group it fell behind after 2.5 to 8 minutes in every run there.

**Rejected:** *waking every row put off at each recovery*, since the rows of the destinations still stopped are the
oldest, and every claim takes them, and puts them off again, before it reaches a healthy one. In the outage
above, the healthy partition fell from 100 events/s to between 0 and 80 within a minute, and its events were almost
5 minutes late after 7.5 minutes and over 7 by the end; *waking the rows when a probe fails, to have the next
one sooner*: over 90 s, the healthy partition's longest delay rose from at most 1 s to 3 s; *asking the dispatcher about
the waiting rows read back from the table*, which reads the whole backlog at each recovery, payloads included for a
router that uses them; *a destination column*, a schema change and a write for something the relay's memory holds.

Measured after a 40 s block at 800 events/s with small payloads, the blocked backlog drained in about 8 s, as
without any delay; after 60 s with 10 aggregates per partition, in about 35 s, since each aggregate goes out in
order. In one run a single partition came back 20 s after the others: the producer had one send without an
outcome for that long, and its rows went out within 2 s of the acknowledgement.

**The healthy partition shares the relay with the backlog while it drains**: the rows put off have one place in five
and those the new events leave free, but the rows queued behind them are fresh and older than the new events, as after any outage. With a
claim that took the oldest rows first whatever they were, its events were late by up to 4 to 6 s during those 8 s, and by up to 15 s with 10
aggregates per partition, then went back to normal. With 30 KB payloads, where the relay was already at its
limit before the block, the drain took about 53 s and new events waited up to 45 s.

### 3.7 Cleanup (`cleanup`) — Q12

Default: periodic **batch `DELETE`** of terminal rows older than the retention window (default 14 days),
in chunks to avoid long locks. **Each pass deletes chunk after chunk until a chunk comes back short**, so
one pass clears everything past the cutoff: one chunk per interval would cap the rate at
`cleanupBatchSize / cleanupInterval` (about one row a second with the defaults), and an outbox busier than
that would grow without bound. The cutoff is fixed for the pass, so the pass ends. Such a pass can run
for minutes on a large backlog, so cleanup has **a thread of its own**: on the one the other periodic jobs
share it would hold back the bucket lease renewal (§3.2), the pause refresh and the lease reclaim (§3.5)
until it ended, long enough for a bucket lease to expire under an instance that is still running. The
metrics reading (§4) has a thread of its own for the same reason.
```sql
DELETE FROM tandem_outbox
 WHERE id IN ( SELECT id FROM tandem_outbox
                WHERE status IN (2, 4)              -- DONE / DISCARDED
                  AND created_at < :doneBefore        -- relay-computed cutoff, see below
                ORDER BY id
                FOR UPDATE SKIP LOCKED                -- see the multi-instance note below
                LIMIT :chunk );
```
Unlike every lease deadline (§3.2), the cutoff is the one timestamp computed on the **relay**
(`clock.instant() - retention`, hence the injectable `Clock` on `WorkerPool`) rather than with the DB's
`now()`. This is deliberate: it keeps the retention window testable with a controllable clock, and a
relay-to-DB clock offset only shifts *when* terminal rows are deleted — over a window of days, never
what gets delivered. Do not copy this pattern for anything that gates delivery.
**Time-partitioning** on `created_at` (drop old partitions) is an opt-in alternative for high volume
(instant drop, no bloat) at the cost of partition-management setup.

**Not bucket-scoped or coordinated across instances.** Unlike claim (§3.3, bucket-partitioned) or lease
renewal (§3.2, `LEASE`-partitioned), `cleanup` runs against the **whole** `tandem_outbox` table using the
same global predicate, and every `WorkerPool` instance schedules its own `cleanupTick` independently —
regardless of `coordination` mode (`SINGLE` or `LEASE`). With N instances, all N run the same `DELETE`
on the same candidate window every `cleanupInterval`. No row is ever deleted twice: the statement deletes
by `id`, so a pass over ids another instance already removed simply affects zero rows. It is
**redundant** (N instances doing the same scan/delete instead of one), currently accepted rather than
fixed — same pattern as `reclaimExpiredLeases` (§3.5), which is also global and per-instance.

**Concurrent passes are made disjoint by `FOR UPDATE SKIP LOCKED`.** Without a locking clause, two
passes select overlapping id windows and take their row locks in whatever order the executor reaches
them, so each can end up waiting on the other's transaction — a deadlock, which the database resolves by
aborting one pass. `SKIP LOCKED` makes a pass step over the rows another pass holds; those rows are
collected by the next tick, which is what a retention window means.

**Possible optimization (not implemented, left for later):** either (a) scope cleanup to
each instance's currently-owned buckets (`bucket_id` predicate via `BucketSource.ownedBuckets()`, cheap
under `LEASE` since ownership already partitions the fleet, no-op benefit under `SINGLE`), or (b) elect a
single cleanup runner — e.g. the `LEASE` member with the lowest `owner` id, or a dedicated
`tandem_relay_lock`-style advisory lock — so only one instance deletes per tick. (a) is simpler and reuses
existing partitioning; (b) fully eliminates the redundant scan but adds a new coordination primitive for a
job that is cheap and infrequent (15 min default) — likely not worth it unless the redundant `DELETE` scan
itself becomes measurably expensive at scale.

---

### 3.8 In-process status (`WorkerPool.status()`)

A read-only snapshot of the pool's own state — `RelayStatus`: `instanceId`, lifecycle `state`
(`STOPPED`/`RUNNING`/`STOPPING`), `coordination`, `workersConfigured`/`workersAlive`, and
`oldestWorkerCycle` (the least-recently-progressed live worker's last completed claim cycle). What an
embedding application's own readiness/liveness probe reads — Tandem draws no health verdict from it
(no threshold, no DOWN/UP), the same reasoning as shipping no logging configuration (AGENTS.md's
Logging section) or metrics export config: deciding what an acceptable worker deficit or cycle age is
stays the application's call.

**Never queries the database.** This is the contract, not an incidental property — it is what makes
`status()` safe to call at probe frequency (every few seconds, on every instance) at zero cost.
Backlog size/age, failed and blocked counts are deliberately absent for the same reason they are not
folded in here: they are already reachable through `OutboxStore.lag()`/`failedCount()`/`blockedCount()`,
where the caller controls query cadence and caching. Bucket ownership and coverage are absent because
under `LEASE` both are lease-table queries (`BucketLeaseManager.ownedBuckets()`/`uncoveredBuckets()`,
§3.2) — reading them at probe frequency would turn a liveness check into load on `tandem_bucket_lease`.

**`oldestWorkerCycle`, not just `workersAlive`.** A live `Thread` is not a working one — a worker
blocked inside a JDBC call that never returns stays `Thread.isAlive() == true` forever, which
`workersAlive` alone cannot distinguish from a healthy idle worker. Each worker stamps a per-index
`AtomicLongArray` entry with the current instant immediately after a claim-cycle **completes without
throwing** (`WorkerPool.runWorker`) — claiming zero rows still counts as progress (an idle relay is a
working relay); an iteration that throws before completing does not advance the stamp, so a worker
stuck failing every cycle shows an ageing timestamp instead of a fresh one. Starting a worker thread
stamps its entry immediately, before the thread runs its first cycle, so a worker that hangs on its
very first claim reports an ageing timestamp from start time rather than an absent one.
`workersConfigured` vs. `workersAlive` is the other half of the picture: the gap matters more than
either absolute number, since a died thread is restarted automatically (§3.1) and a transient deficit
during that restart is normal — a persistent one is a worker dying in a loop.

### 3.9 Write-side ordering detection (`PublishOrderWatermarks`)

HLD §4.2 makes "writers to one aggregate are serialised" a precondition Tandem depends on and cannot
enforce. When it is violated the relay publishes an aggregate's events out of the order they were
meant to go in, and this is where that becomes visible — the only place it ever is.

**Which ordering each row is judged on depends on whether it has a `seq`** (HLD-seq §6.1). A row the
application numbered is checked against that number, the one ordering independent of the order rows
were physically inserted. A row written `unsequenced()` is checked on its `id`, the only ordering it
has. A watermark records
which of the two it holds, and a change resets the entry rather than comparing a `seq` against an `id`,
so the row on which an aggregate switches modes is not judged at all.

**The two reports differ in what they may conclude.** On the `id` key the head-of-chain gate leaves the
commit-order race below as the only way the order can invert, so *"writers are not serialised"* follows
by construction. On the `seq` key the same observation also admits an application numbering its events
inconsistently with its own insert order — a defect, but not a concurrency one — so that message states
the disagreement and stops there. One counter serves both: the metric is the alert, the message is the
diagnosis.

**Why it cannot be found afterwards.** The hazard is a commit-order inversion: `id` is assigned at
INSERT, visibility is decided at COMMIT, so a row inserted first but committed second is invisible to
the claim's snapshot while its successor is published. Once both commit, the table is left in *perfect*
order — `seq` 1 on the lower `id`, `seq` 2 on the higher — so no query over `tandem_outbox` can tell
that anything went wrong. Neither `UNIQUE (aggregate_id, seq)` (two different values) nor the
head-of-chain gate (§3.3, which cannot see an uncommitted row) fires. Only the relay, at publish time,
witnesses the sequence that actually went out. Pinned end to end by `CommitOrderReorderIT`, which also
shows the result is identical at `bucketCount` 1 and 256 — one aggregate always hashes to one bucket, so
serialising the *relay* does not compensate for an unserialised *write side*.

**Where the check runs.** Where the worker drains its acks (`RelayWorker.cycle`, and `flushDone` on stop), on the worker's own thread, never in the
dispatch completion handler. That placement is forced rather than chosen: completions must not touch the
database (§3.4), and the disambiguation below issues a query. It pays twice over — the acked queue is
FIFO over completion order, so draining it *is* the publish sequence, and the watermarks are reached
from one thread only and need no synchronization. The check runs strictly **after** the mark `DONE` commits (§3.4.1), so
a diagnostic can never leave a delivered row `IN_FLIGHT` waiting out a lease.

**The verdict.** Against the last `seq` published for that aggregate: greater (or first seen) advances
the watermark; **equal** is an at-least-once redelivery after a lease reclaim, not an ordering fault;
**lower** is a suspicion, not yet a finding.

**Disambiguating a suspicion.** A replayed row and a reordered one are byte-identical on every field
except `replays` ([HLD-seq.md](HLD-seq.md) §6.2), so a suspicion triggers a single primary-key `OutboxStore.replaysOf(id)`
lookup — `replays > 0` suppresses it, `0` reports it (`ERROR` with the row and aggregate identifiers,
plus `TandemMetrics.incrementOrderViolation()`). Two rules that are easy to get wrong and are pinned by
tests: a suppressed row **never lowers the watermark** (it would mask the next genuine regression), and
an **unknown** count — the port's default, which is what any `OutboxStore` decorator that forgets to
forward the method returns — suppresses too, since a replay cannot be ruled out. So does a lookup that
fails, with a `WARNING` naming the row: the deliveries are already recorded, and the suspects behind it
are still judged. The lookup stays off
the hot path by construction: it runs only in the already-rare backwards branch, so `replays` is
deliberately **not** in `claimBatch`'s projection, which is also what lets a relay older than the column
run against a migrated database (HLD §1.4).

**Bounded, and knowingly partial.** `PublishOrderWatermarks` is an LRU capped at **4096 aggregates per worker** —
a fixed constant, not a knob. Unbounded tracking would leak one entry per distinct aggregate for the
life of the process. Eviction degrades detection exactly as a relay restart already does, which the
design accepts: this under-reports and never over-reports. A `LEASE` rebalance moving buckets to
another instance loses the watermarks for their aggregates the same way, and `SINGLE` with several
instances splits one aggregate's history across peers with nothing marking the division — the full list
of when the memory is lost, and when it survives, is in HLD-seq §6. Set
`RelayConfig.orderViolationDetection` to
`false` (Spring: `tandem.relay.order-violation-detection`) where writers are serialised by construction
and the signal is not wanted — nothing is then allocated at all.

### 3.10 Post-commit wakeup (`WakeupSource`) — opt-in

The idle backoff prices a stream well and cannot price silence: the first row after a quiet stretch
waits up to `pollInterval` however the ramp is tuned. A wakeup removes that one case by telling the
relay a bucket has been written to, instead of waiting for it to find out
([dispatch-latency.md](dispatch-latency.md) §3.4, §6). It is **off by default**, and everything about
its design follows from one rule: it may only make discovery faster, never make delivery depend on it.

- **The signal carries a bucket number and nothing else.** The database stays the only source of
  truth for what is pending; a signal that carried work would be a delivery channel, with all the
  ways one can drop, reorder or overflow.
- **The write side emits it inside the caller's transaction.** With `Wakeup.PG_NOTIFY`,
  `JdbcOutboxRepository` follows the insert with one `pg_notify` over the distinct buckets that call
  wrote, on the caller's own connection: PostgreSQL delivers it when the transaction commits and
  discards it when it rolls back, so a signal can never announce a row that does not exist. One
  statement per `insert`/`insertAll` call, whatever the row count, and nothing at all under the
  default `Wakeup.NONE`.
- **The relay side subscribes on a connection of its own.** `PgNotifyWakeup` holds one connection for
  the relay's lifetime, `LISTEN`s on `tandem_wakeup`, and hands each bucket number to the pool. It
  reconnects with full jitter after a failure and asks for a full sweep of every worker whenever it
  subscribes, since nothing emitted while it was disconnected was delivered. It hands the failed
  connection back before waiting out the backoff, so the wait holds no connection the pool could lend
  and `stop()` wakes it at once. It logs and stops for
  good only when the PostgreSQL driver is absent, where retrying could not help.
- **The connection goes back to the application's pool clean, and only once the listener is done with
  it.** On a pooled `DataSource`, closing a connection returns its session to the pool instead of
  ending it. So the listening thread itself ends the subscription: `stop()` only clears the flag that
  its receive re-checks every second, and the thread then runs `UNLISTEN *` before the close. A session
  handed back still listening would have every insert's notification queued on it by the driver for an
  application that never reads them; one closed from another thread would be lent out while the
  listener still reads it. Closing and interrupting from outside remain only for a receive that does
  not return.
- **`WorkerPool` maps a bucket to the one worker that owns it** (`bucket % workerCount`,
  `WorkerWakeups`), so a wakeup costs one worker a claim, not the whole pool. A signal arriving while
  its worker is mid-claim is remembered rather than dropped: that is the case the mechanism exists
  for, and dropping it would leave the row it announces waiting a full interval.
- **The one thing the signal can do to a writer is fail.** `pg_notify` is a statement in the caller's
  transaction, so an error there (the documented case is a full cluster-wide notification queue, which
  a listener that stops draining can cause) aborts that transaction like any other failing statement.
  Swallowing it would change nothing: a statement that errored has already poisoned the transaction.
  This is the price of emitting from inside the transaction, and it is the same price that buys the
  guarantee a signal never announces a row that does not exist.
- **Under `LEASE` a signal reaches every instance, so the pool filters it by ownership.** `LISTEN` is
  a broadcast: each listener receives every notification, and with `N` instances roughly `(N-1)/N` of
  them name buckets this one does not own. Acting on those costs a claim that can only find nothing —
  twice over, since the claim re-reads ownership itself — and it was measured as about half of what
  the wakeup adds to the database (dispatch-latency §3.4). `WorkerPool` therefore drops a signal whose
  bucket it neither owns nor may claim (paused, §4.1 of HLD-admin-api), against a **snapshot of the
  owned set refreshed on the heartbeat tick**: `BucketSource.ownedBuckets()` is a live query (§3.2), so
  consulting it per notification would cost more than the wakes it saves. A snapshot that is a few
  seconds stale is harmless in both directions — a signal for a bucket just released wakes a worker
  that claims nothing, and one for a bucket just acquired is dropped and the row found by the next
  poll, which is the degradation the whole mechanism is built to tolerate. A refresh that **fails keeps
  the previous snapshot** rather than emptying it: ownership a few seconds old costs at most a claim
  that finds nothing, while an empty snapshot would silence every signal until a refresh succeeded
  again. With no `WakeupSource` wired the snapshot is **not maintained at all**, since nothing can read
  it and refreshing it is itself the lease query. A **sweep**
  (`Listener.wakeAll`) is deliberately not filtered: it says only that something was missed, so every
  worker re-checks its own slice. Under `SINGLE` the filter only ever removes paused buckets, since one
  instance owns them all. **Measured** at 400 events/s with two instances: the filter removes 298
  transactions/s, a third of the wakeup's overhead, with the latency percentiles unchanged
  (dispatch-latency §3.4).
- **Every other failure mode is the polling default.** No adapter, an adapter that cannot connect, a
  connection pooler in transaction-pooling mode silently eating the subscription, a writer emitting
  what this relay does not listen for, a payload it cannot parse: each costs latency and only
  latency. Which also means a broken wakeup is **invisible** without watching the latency itself.
- **PostgreSQL only.** MySQL has no equivalent primitive (§5.4), so a MySQL deployment stays on the
  adaptive backoff, permanently.

Wiring is explicit, on both sides and independently: `JdbcOutboxRepository.builder(dataSource,
bucketCount).wakeup(Wakeup.PG_NOTIFY).build()` for the writer, and `WorkerPool.builder(...)
.wakeupSource(...)` for the relay (`WakeupSource.forWakeup(Wakeup.PG_NOTIFY, dataSource)`). Under
Spring both sides read the same key, `tandem.outbox.wakeup: pg-notify`, for the same reason
`bucket-count` is shared: it is a value the two sides have to agree on
(LLD-spring-config.md §2.1).

---

## 4. Metrics

Emitted through the `TandemMetrics` port (no Micrometer dependency here). Mapping to [HLD-monitoring.md](HLD-monitoring.md) §1:
`recordLag` / `recordLagAgeSeconds` (both from `OutboxStore.lag()` — a **single** query returning the
count of PENDING rows and the oldest `created_at`, so the two gauges always describe the same instant;
read every `metricsInterval`, default 10 s, on a thread of its own: the readings grow with the backlog and
must not hold back the lease heartbeat or the reclaim, §3.7), `recordFailed` (from `OutboxStore.failedCount()`, the same
cadence — a **live** count of `FAILED` rows, not a tally of failure events: a row can leave `FAILED`
via the admin `DISCARDED` transition, and only a fresh read reflects that; an event-driven counter
would never go back down, permanently misreporting a resolved incident as still open),
`recordBlocked` (from `OutboxStore.blockedCount()`, same cadence — `PENDING` rows sitting behind a
`FAILED` row of their aggregate, which the head-of-chain rule (§3.3) makes permanently unclaimable
until an operator resolves the head. **Not subtracted from `lag()`**: they are undelivered events, and
a backlog gauge that hid them would read healthy while an aggregate is entirely stalled. Reported
separately because without it a single terminal failure makes `lag.age_seconds` climb for ever and
latches any alert built on it — see [HLD-monitoring.md](HLD-monitoring.md) §3. The query is driven from the `FAILED` rows, grouped by
aggregate, then range-scanned forward on `idx_tandem_outbox_aggregate`, so its cost tracks the number
of blocked rows rather than the size of the outbox; `idx_tandem_outbox_failed` was added for the
`status = 3` step it shares with `failedCount()`, which until then seq-scanned the whole table on every
tick),
`incrementPublished` (on `markDoneBatch`), `recordPublishLatency` (§3.4 — one sample per successfully
published row, computed on `RelayWorker`'s completion handler at the ack instant, never on the
`markDoneBatch` cadence; unlike every gauge above it needs no DB round trip of its own, since both ends
of the measurement — `row.createdAt()` and the ack — are already in hand), `incrementRetry`, `incrementLeaseExpired`
(reclaim count), `recordActiveWorkers` and `recordWorkerCycleAgeSeconds` (both from one `WorkerPool.status()`
call, §3.8 — an in-process, database-free reading, unlike every other metric in this list; the second
is what separates a worker merely alive from one making progress, since `Thread.isAlive()` cannot),
`recordUncoveredBuckets` (from `BucketSource.uncoveredBuckets()`,
same cadence as `lag()`/`failedCount()` — a bucket that is free/expired in `tandem_bucket_lease` **and**
has `PENDING` rows waiting; the `EXISTS` against `tandem_outbox` rides the existing
`idx_tandem_outbox_dispatch` partial index, so the query scans only `tandem_bucket_lease`'s `B` rows, no
new index needed. Empty under `SINGLE` — there is no lease table to stall; `BucketLeaseManager` is the
only implementation), `recordStoppedDestinations` (in-process too: the distinct names among the rows the workers
remember having put off, §3.6. Each worker publishes its own set at the end of a cycle, and only with an adapter
wired; the reading merges them, since two workers may hold rows back for the same destination),
`incrementDiscarded` (one call per row the relay itself wrote as `DISCARDED`, never for an operator's discard) and
`recordDiscardSuspended` (in-process: whether the instance's guard is refusing discards, after giving it the chance
to allow them again; always `false` without a failure handler; both since 1.1).

**No adapter = no cost.** With no `tandem-micrometer` adapter wired, the `TandemMetrics` port is
the no-op default ([HLD-monitoring.md](HLD-monitoring.md) §1), so each metric's **computation is guarded on `isEnabled()`** — the lag,
failed-count, blocked-count, and uncovered-bucket readings go further and are **never scheduled at
all**, so their queries never run. The `config.invalid` fail-fast metric
(§3.5) is the one exception — it is recorded once at startup regardless, before aborting.

---

## 5. PostgreSQL vs MySQL

This section is about a **different engine**. Engines that *are* PostgreSQL (managed, hosted or
derived) need none of it: what Tandem requires of an engine, which majors CI verifies, and which
engines are permanently out of scope are stated in
[guide/compatibility.md](../guide/compatibility.md).

The MySQL port is **not built** (Q28). This section is the specification it must follow. Everything
below was **verified by experiment against MySQL 8.4.11 and `postgres:16-alpine`**, not derived from
documentation — an earlier draft of this section claimed the claim strategy was "already portable",
and §5.2 is the measurement that disproved it.

### 5.1 What actually differs

| Concern | PostgreSQL | MySQL 8 |
|---|---|---|
| Bucket function | computed in Java (`BucketHash`, LLD-core §4) — engine-independent | same Java value (no DB hash function) |
| `SKIP LOCKED` | yes | yes (8.0+), but see §5.2 — the locking clause alone does not carry the semantics over |
| Transaction isolation | `READ COMMITTED` (engine default) | `REPEATABLE READ` (engine default) — **must be overridden**, §5.2 |
| `RETURNING` | yes (single CTE + `RETURNING`) | not supported → two-step claim, §5.3 |
| Array bind (`= ANY(?)`) | yes (`Connection.createArrayOf`) | not supported by Connector/J → generated `IN (?,?,…)` |
| `LIMIT` inside `IN (subquery)` | yes | `ERROR 1235` → wrap in a derived table |
| Subquery over the table being updated | yes | `ERROR 1093` → same derived-table wrapping |
| Locking-clause order | `… FOR UPDATE SKIP LOCKED LIMIT n` | **reversed**: `… LIMIT n FOR UPDATE SKIP LOCKED`; the PostgreSQL order is a syntax error |
| Unique-violation detection | `SQLSTATE 23505` | `SQLSTATE 23000` + **vendor errno 1062** (23000 alone is any integrity violation) |
| `key` as a column name | legal unquoted | **reserved word** → backticks, or the statement fails to parse |
| Types | `JSONB`, `TIMESTAMPTZ`, `BIGINT GENERATED … IDENTITY` | `JSON`, `DATETIME(3)`/`TIMESTAMP(3)`, `BIGINT AUTO_INCREMENT` |
| Sub-second clock | `now()` | `now()` is **second-precision** — every lease expression needs `now(3)` |
| Partial indexes | yes | not supported → full index with `status` as the leading column |
| JSON round-trip | `jsonb`, keys normalised | `JSON`, keys normalised — payload/headers port unchanged |

### 5.2 The claim: isolation level is load-bearing

**Tandem has always run at `READ COMMITTED`.** It never had to say so, because that is PostgreSQL's
default and the code never sets a level. MySQL defaults to `REPEATABLE READ`, and under that default
the relay **scales negatively**.

The head-of-chain claim (§3.3) makes the optimiser choose **`PRIMARY`** as the access path — not
`idx_tandem_outbox_dispatch` — in order to satisfy `ORDER BY id LIMIT n`. (The same preference has a
cost on PostgreSQL that has nothing to do with locking, and is why v5 adds
`idx_tandem_outbox_pending_id`: see §3.3.) Under `REPEATABLE READ`
every row *examined* takes a next-key lock, whether or not it matches the `WHERE`. Measured with
one worker of four claiming a batch of 10 from buckets `{0,4}`, over 200 000 rows across 400
aggregates and B = 8:

| Isolation | Rows returned | Locks taken | Spread |
|---|---|---|---|
| `REPEATABLE READ` | 10 | **37** | **all 8 buckets** — 27 of them on rows owned by other workers |
| `READ COMMITTED` | 10 | **10** | buckets 0 and 4 only |

So under the default, bucket granularity — the property the entire worker/instance isolation rests
on — **disappears**. Throughput, same workload, 15 s per run, batch 10:

| Configuration | 1 worker | 4 workers | Scaling | Mean claim latency, 1 → 4 |
|---|---|---|---|---|
| MySQL, `REPEATABLE READ` | 345 rows/s | **216 rows/s** | **0.63× — negative** | 25.9 ms → 138.8 ms (peak 1.79 s) |
| MySQL, `READ COMMITTED` | 307 rows/s | **1 073 rows/s** | **3.49×** (87%) | 29.5 ms → 32.8 ms |
| PostgreSQL (the committed CTE claim) | 693 rows/s | **2 467 rows/s** | 3.56× (89%) | 13.8 ms → 15.2 ms |

Four workers under `REPEATABLE READ` are **37% slower than one**. `READ COMMITTED` restores
PostgreSQL-class scaling.

**The failure mode is silent.** No deadlock, no lock-wait timeout, and effectively no empty batches
(12 out of 353 cycles) — the loss is pure lock *waiting*. A functional integration suite passes green
while production throughput collapses, so **the MySQL test matrix must assert concurrent throughput**,
not just correctness; nothing else detects a regression of this shape.

`READ COMMITTED` is also the semantically correct level here, not merely the faster one: the
head-of-chain `NOT EXISTS` must see the latest committed state of the aggregate's chain, not a
transaction-start snapshot. Weakening the level costs nothing Tandem relies on — exclusivity during
publish is carried by `status = IN_FLIGHT` plus the `locked_until` lease, never by an open
transaction (Q9).

**Recommended mechanism (pending decision):** set the level on the relay's own claim transaction in
the adapter — `Connection.setTransactionIsolation(TRANSACTION_READ_COMMITTED)`, restored in a
`finally`, since the `DataSource` belongs to the application and is normally pooled. Requiring the
operator to configure `transaction_isolation` server-side is the alternative, and is worse: a
deployment that misses it does not fail, it silently loses ~4× throughput (§1.1 — sensible defaults
over configuration). Either way the client write-side is untouched; only relay connections are
affected.

**The disjoint-bucket invariant is now load-bearing and must be stated as such.** Concurrent claims
never overlap: `WorkerPool.sliceFor` shards by `bucket % workerCount == index` within an instance,
and `LEASE` gives each instance exclusive bucket ownership across instances (§3.2). Under
`READ COMMITTED` that is what keeps workers off each other's rows. It was an implicit consequence of
the design before; on MySQL it is a precondition for throughput, and a change to worker sharding
that broke it would degrade silently.

### 5.3 Statement-level rewrites

The claim (§3.3) becomes two statements in **one explicit transaction** — a real change from the
PostgreSQL path, where every operation runs on autocommit (Q9): `SELECT … ORDER BY id LIMIT n FOR
UPDATE SKIP LOCKED`, collect the ids, then `UPDATE … WHERE id IN (:selected_ids)`. Do *not* re-`SELECT
… WHERE locked_by=:me AND status=1` instead: it also returns prior-cycle rows still `IN_FLIGHT`,
causing double dispatch. The locking read returns the row data *before* the update, so the adapter
synthesises the post-claim state (`status`, `locked_by`, `locked_until`) onto the returned
`OutboxRecord` rather than reading it back. The run (§3.3) belongs to the claim and ports with it: the
locked heads' following rows are read in the same transaction, before the `UPDATE`, with the same stop
rule; the port, like the rest of this section, has not been measured with runs.

`BucketLeaseManager` (§3.2) is the other substantial rewrite: **four** of its statements depend on
`UPDATE … RETURNING bucket` (claim-deficit, release-excess, release-all, member prune), and two also
hit `ERROR 1235`/`ERROR 1093`. Each becomes a locking `SELECT` followed by an `UPDATE`/`DELETE` in the
same transaction.

Ten of the eleven SQL-carrying classes need dialect-specific statements — `JdbcDiscardService` is the
only one already portable. The `tandem_meta` upserts (`JdbcBucketCountStore`, `JdbcRelayControl`,
`JdbcRelayControlSource`) map `ON CONFLICT … DO UPDATE/DO NOTHING` to
`ON DUPLICATE KEY UPDATE` / `INSERT IGNORE`, and every reference to the `key` column needs backticks.

### 5.4 Schema mapping

The MySQL baseline (`schema/mysql/tandem-baseline.sql`, still to be written) keeps the same table and
column names: it is the same long-lived contract, evolving additively (§1.4). The partial
indexes of §1.1 have no MySQL equivalent and become full indexes with **`status` as the leading column**
(`(status, bucket, id)`, `(aggregate_id, status, id)`, …). A generated-column workaround buys nothing:
MySQL indexes `NULL`s, so the "partial" index would not actually be sparser. The trade-off is real and
should be stated to operators: these indexes cover `DONE` rows too, so they grow with the whole table
between cleanup passes, unlike their PostgreSQL counterparts.

Timestamps need a decision at the schema level: `DATETIME(3)` with the session pinned to UTC, or
`TIMESTAMP(3)` with `connectionTimeZone=UTC`. `rs.getObject(col, OffsetDateTime.class)` behaves
differently across the two, and every lease is compared against the DB clock — this is the easiest
correctness trap in the port to miss.

Bucket seeding replaces `generate_series` with a recursive CTE (verified: seeds B = 256 rows).

### 5.5 Still open (Q28)

- **Adapter structure** — a `SqlDialect` seam inside `tandem-jdbc` with the engine detected from
  `DatabaseMetaData`, versus a separate module. Roughly 2 400 of the module's 3 400 lines
  (`WorkerPool`, `RelayWorker`, `BucketLeaseManager`, backoff, config) are engine-neutral
  orchestration that a second module would duplicate.
- **Test matrix** — which suites run against both engines, and where the concurrent-throughput
  assertion called for in §5.2 lives.
- **Gap locks at scale** — §5.2's measurements are single-node, B = 8, with a stored-procedure
  harness in which *neither* engine pays a JDBC round-trip. The real two-step claim pays one more
  than PostgreSQL's single CTE, so the measured MySQL/PostgreSQL throughput gap is a **lower bound**.
  Behaviour under `LEASE` with several instances is not yet measured.
- `mysql-connector-j` is GPLv2-with-FOSS-exception and must stay **test-only**, never a redistributed
  dependency (THIRD-PARTY-NOTICES stays unchanged).

---

## 6. Basic-round configuration defaults

The defaults the basic round needs (the full property reference is the `tandem.*` contract in the Spring modules, LLD-spring-config §2):

| Setting | Default | Notes |
|---|---|---|
| `bucketCount` (B) | 256 | immutable after first deploy (B5) |
| `coordination` | `SINGLE` | `SINGLE` (one relay instance owns all buckets, no table) or `LEASE` (lease-partitioned, any number of instances); statically declared (§3.2) |
| `instanceId` | derived `host-pid-<rand>` | `LEASE` only: unique lease owner (≤ 64 chars); operator may override for stability across restarts |
| `bucketLease` | 30 s | `LEASE` only: bucket-ownership lease, renewed each `reclaimInterval`, so it **must be longer** than that (refused at build otherwise: a shorter lease expires before it is renewed and leaves buckets uncovered); **independent** of `rowLease` (§3.2/§3.5) |
| `workersPerInstance` | 4 | per-process worker threads |
| `pollInterval` | 100 ms | **ceiling** of the idle backoff when claims keep returning empty, ±20% jitter; not a per-batch sleep (§3.1). Bounds discovery latency for a quiet bucket and the idle query load. A cycle that *throws* backs off from here exponentially, capped at `reclaimInterval` |
| `pollIntervalFloor` | 10 ms | where that backoff restarts after a claim that returned rows, so what a row of a live stream waits (§3.1). Capped to `pollInterval`; equal to it means a fixed interval |
| `pollBackoffFactor` | 2.0 | growth per consecutive empty claim, from the floor to the ceiling (§3.1). Must be `> 1` |
| `batchSize` | 100 | claim batch = **per-shard in-flight concurrency window** (§3.4). A send waiting for more than 1 s leaves the window, up to `5 × batchSize` rows in flight per worker; both values are fixed |
| `maxRowsPerAggregate` | 16 | consecutive rows of one aggregate a claim takes, head included, within `batchSize`; also the crash duplicate bound (§3.3) |
| `rowLease` | 60 s | row IN_FLIGHT lease; **hard invariant `rowLease > delivery.timeout.ms`** (default = 2×); relay fail-fasts otherwise; should also exceed `max.block.ms` + `delivery.timeout.ms`, `WARN` otherwise (§3.5) |
| backoff | base 1 s, ×2, cap ~5 min, max 10 attempts | full jitter (§3.6) |
| failure handler | none | an event whose retries are over blocks its aggregate (§3.4.2). A collaborator of `WorkerPool`, not a `RelayConfig` field |
| `discardGuardLimit` | 10 | discards a failure handler may have in one window, for the whole instance; 0 never discards (LLD-failure-handler §3) |
| `discardGuardWindow` | 1 min | that window; must be positive |
| `retention` | 14 days | cleanup of DONE/DISCARDED (§3.7) |
| `metricsInterval` | 10 s | how often the lag gauges are read, on a thread of its own; the job is **only scheduled when a metrics adapter is wired** (§4) |
| `logEveryRows` | 10,000 | per-worker `INFO` progress log every N dispatch outcomes (ok + ko combined) — a row-count cadence, not a clock one, so an idle relay stays silent; unlike `metricsInterval`, always on, no adapter needed |
| `wakeup` | `NONE` | post-commit signalling (§3.10), opt-in on each side separately: `Wakeup.PG_NOTIFY` on `JdbcOutboxRepository` emits, a `WakeupSource` on `WorkerPool` listens. Not a `RelayConfig` field, since each side is a collaborator rather than a setting |
| `topicSuffix` | `-topic` | LLD-kafka §5 |
| `defaultContentType` | `application/json` | LLD-kafka §3.2 |

The maintenance intervals (`reclaimInterval`, `cleanupInterval`, `metricsInterval`) are refused at build below
1 ms: their jobs are scheduled in whole milliseconds, so a shorter one would only fail at start.

The **baseline DDL** to create is `tandem_outbox` + its indexes (HLD §5.1) plus, for the `LEASE`
coordination mode (§3.2), `tandem_bucket_lease` + `tandem_relay_member` (§1). Optional features add
their tables only when enabled.

**Delivery (decided):** the schema's source of truth is a **Liquibase changelog per DB**, committed at
[`schema/postgres/changelog/`](../schema/postgres/changelog/); **the library does not run migrations
itself** — Tandem ships the changelog, the operator applies it. Liquibase is a build-time tool only
and is **not a dependency of any published module**: it never reaches an adopter's classpath, and the
minimal-client-footprint rule (§1.3) is untouched.

Two ways to consume it, both producing the same schema:

- **Liquibase users** point `liquibase update` (or `spring.liquibase.change-log`) at
  `db.changelog-master.xml` and get change tracking with it. The changelog ships **inside the
  `tandem-jdbc` jar** under `tandem/schema/postgres/changelog/`, so it can be referenced as
  `classpath:` without copying files out of the repository. That resource path is a published
  contract — renaming it breaks every configuration that names it.
- **Everyone else** applies the flat
  [`schema/postgres/tandem-baseline.sql`](../schema/postgres/tandem-baseline.sql) to an empty
  database, exactly as before. That file is **generated** from the changelog
  (`./gradlew generateBaselineSql`) and must never be hand-edited; `check` regenerates and compares
  it, so a changelog change that is not reflected there fails the build rather than drifting in
  silence.

A changeset that has shipped is **immutable** — an operator's `DATABASECHANGELOG` already records its
checksum — so a schema change appends a new `v<n>` file rather than editing an existing one. Only text
*inside* a changeset reaches the generated baseline, which is why the section headings and rationale
live within the changesets they describe. Adopting Liquibase on a database created from an earlier
flat baseline needs one `liquibase changelog-sync` to record the already-applied changesets.

The MySQL changelog (`schema/mysql/…`) is **pending Q28** — the schema mapping it must follow
(status-prefixed indexes, timestamp precision, bucket seeding) is specified in §5.4; the `bucket` is
computed in Java so there is no DB bucket function to port.
The schema must stay **additive** across versions (§1.4). Two build gates hold it to that against the
previous release: every shipped changeset stays byte-identical, and the previous release's adapter runs on
a database it populated and the current changelog upgraded (LLD-api-stability §5).

## 7. Manual wiring without Spring (basic round)

The basic round runs with **no Spring** — assemble the pieces directly:

```java
// write-side (call inside your own @Transactional):
OutboxRepository repo = new JdbcOutboxRepository(dataSource, bucketCount);
repo.insert(OutboxMessage.builder()...payload(bytes).build());   // payload is byte[] (you serialize)

// relay (embedded, or its own process):
OutboxStore       store      = new JdbcOutboxStore(dataSource, cfg.maxAttempts());
TopicRouter       router     = TopicRouter.kebabWithSuffix("-topic");
OutboxDispatcher  dispatcher = new KafkaRelay(kafkaProps, router, kafkaCfg); // tandem-kafka

// SINGLE (default — a single relay instance):
WorkerPool        relay      = new WorkerPool(store, dispatcher, cfg);      // §3.1, owns all buckets

// LEASE (multiple relay instances — embedded-multi-replica or standalone):
//   BucketSource.forCoordination picks embedded(B) for SINGLE, a BucketLeaseManager for LEASE.
//   The source is required under LEASE: the pool holds ports only and cannot build it, so start()
//   refuses a LEASE config left on the embedded default rather than run it as embedded.
BucketSource      buckets    = BucketSource.forCoordination(cfg, dataSource);   // §3.2
WorkerPool        relay      = WorkerPool.builder(store, dispatcher, cfg)
                                   .bucketSource(buckets).build();

// With Admin-API pause/resume support (HLD-admin-api §4.1): a RelayControlSource publishes this
// instance's coordination mode to tandem_meta, caches the desired pause state, and heartbeats on the
// same cadence (for RelayStatus.state == DOWN). reclaimInterval is also the heartbeat cadence,
// published once at startup so the admin can compute a staleness threshold:
RelayControlSource control    = new JdbcRelayControlSource(dataSource, cfg.coordination(), cfg.reclaimInterval());
WorkerPool        relay       = WorkerPool.builder(store, dispatcher, cfg)
                                   .bucketSource(buckets).controlSource(control).build();

// With the post-commit wakeup (§3.10): a WakeupSource, and the matching Wakeup on the write side.
// Both sides are opt-in and independent: either one alone is harmless, and neither is on by default.
OutboxRepository  repo        = JdbcOutboxRepository.builder(dataSource, bucketCount)
                                   .wakeup(Wakeup.PG_NOTIFY).build();
WakeupSource      wakeup      = WakeupSource.forWakeup(Wakeup.PG_NOTIFY, dataSource);
WorkerPool        relay       = WorkerPool.builder(store, dispatcher, cfg)
                                   .bucketSource(buckets).controlSource(control)
                                   .wakeupSource(wakeup).build();

relay.start();
// on shutdown: relay.stop();   // graceful — buckets released (LEASE), in-flight recovered by row lease
```

**Serialization in the basic round.** There is **no default `PayloadSerializer` without Spring** (a
JSON default ships in `tandem-spring-producer`; LLD-core §2.4). So in the basic round the client **serializes
the payload to `byte[]` itself** and passes the bytes (optionally setting `contentType`, persisted to
`headers["content-type"]`, §2). The end-to-end `TandemTestContainer` test does the same — it serializes
a sample payload to bytes and asserts the CloudEvent body on the topic (LLD-test §4).

`tandem-spring-producer` later automates exactly this wiring; nothing here requires it.

---

## 8. Open items touching this module (post basic round)

- **Q6** — full property reference (the `tandem.*` contract in `tandem-spring-producer` / `tandem-spring-relay`, LLD-spring-config §2); the basic-round defaults are in §6.
- **Q28** — the MySQL port. Specified in §5 (verified by experiment); what remains undecided is
  listed in §5.5. Note §5.2: the claim is **not** portable as-is — `READ COMMITTED` is a requirement,
  not a tuning option.
- ~~The `tandem_bucket_lease` table doubles as / aligns with the relay heartbeat-status the Admin API
  needs~~ — **done**: `JdbcRelayQuery`/`JdbcRelayControl` (`tandem-admin`) read/write the same
  `tandem_bucket_lease`/`tandem_relay_member`/`tandem_meta` tables the relay engine already
  maintains; no separate mechanism (HLD-admin-api §4.1).

*(Q17 — producer retriable/permanent classification — resolved in LLD-kafka §4; the verdict rides in
`OutboxDispatchException.isRetriable()`, LLD-core §3.)*
