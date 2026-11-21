# Tandem Inbox: Data Model

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#12-data-model).

The relational model, for the separate shape of the mark ([HLD-stores §2](HLD-stores.md#2-two-shapes-of-mark)),
the only one designed.
PostgreSQL types; the other dialects map them ([HLD-stores §3](HLD-stores.md#3-supported-stores)).

## 1. Tables Tandem Inbox owns

Every table is prefixed `tandem_inbox_`, never `tandem_` alone (Tandem's) and never the bare
`tandem_inbox` that Tandem's causal ordering design names ([HLD-tandem §2](HLD-tandem.md#2-the-projection-inbox-of-tandems-design)).
The library writes only these tables (and, once the embedded shape exists, the application's own).

| Table | Content | Increment |
|---|---|---|
| `tandem_inbox_mark` | One row per `(consumer, source, stream, aggregate_id)` ever seen. | 1 |
| `tandem_inbox_operation` | One row per operation on the marks: reset, skip, delete. | 3 |
| `tandem_inbox_meta` | Key and value pairs, starting with the schema version. | 1 |
| `tandem_inbox_message` | The stored messages of the durable mode. | 10 |

## 2. `tandem_inbox_mark`

| Column | Type | Meaning |
|---|---|---|
| `consumer` | `VARCHAR(255) NOT NULL` | The consumer name. |
| `source` | `VARCHAR(255) NOT NULL` | The producer (`ce_source`). |
| `stream` | `VARCHAR(255) NOT NULL` | A logical name: by default the topic on Kafka, the queue on RabbitMQ; configurable, and the origin topic's for a record read from a retry or dead letter topic ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)). |
| `aggregate_id` | `VARCHAR(255) NOT NULL` | The aggregate, as long as Tandem's own column. |
| `mark` | `BIGINT NOT NULL` | The highest event id applied, or skipped by an operator. |
| `recent_ids` | `BIGINT[] NOT NULL` | The last N ids applied or skipped, newest first, for the diagnosis of [HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer). |
| `last_partition` | `INTEGER NULL` | The partition of the last record applied; `NULL` on RabbitMQ, after a reset, and when that record came from a retry or dead letter topic. |
| `last_offset` | `BIGINT NULL` | The offset of that record; `NULL` in the same cases. |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | When the row last changed. |

- Primary key `(consumer, source, stream, aggregate_id)`. Its prefix serves the bulk operations by
  `(consumer, source)` and `(consumer, source, stream)`; no other index.
- `last_partition` and `last_offset` tell a certain redelivery from a republish
  ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer)). A repartitioned topic changes the
  partition of an aggregate: the comparison then does not apply, and the window decides. Partitions
  are added only once the consumers have drained the old ones
  ([HLD §3.4](HLD.md#34-prerequisite-one-consumer-at-a-time-per-aggregate)).
- A new event is one statement on PostgreSQL:
  `INSERT ... ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE SET ... WHERE tandem_inbox_mark.mark < excluded.mark`.
  It locks the conflicting row even when the `WHERE` is false. When it changes no row, the store reads
  that row, already locked, to report it. A duplicate therefore writes no data but takes a row lock.
- This plain form stays. A guarded form reads the mark first, so that a duplicate takes no lock and
  writes no WAL, and its commit does not wait for the disk. On durable PostgreSQL it re read a whole topic
  about 35% faster, and read new events 1% to 6% slower with about 14% more CPU in PostgreSQL
  ([results](benchmark-results/2026-11-21-first-release/README.md), `run7-durable`). New events are the
  normal case; an adaptive choice of the form, guarded only after a duplicate, is increment 13
  ([HLD §6.1](HLD.md#61-roadmap-after-the-first-release)).
- Not an `UPDATE` followed by an `INSERT`: an `UPDATE` that matches no row locks nothing, and the
  insert of an aggregate's first event can conflict with a concurrent insert of a lower id, which must
  not be read as a duplicate.
- Two consumers racing on the same row are serialized by the row lock, or by the primary key on the
  first event: the second waits for the first to end, then advances the mark if its id is higher,
  sees a duplicate otherwise, and inserts its own row if the first rolled back.
- Under `REPEATABLE READ` or `SERIALIZABLE` the transaction that loses the race fails with a
  serialization failure (`40001`), never with a wrong outcome: a failed attempt, retried like any
  other.
- Verified against PostgreSQL 14, 16 and 18 with deterministic interleavings and under concurrent
  load, by the integration tests of `tandem-inbox-jdbc`
  ([HLD-testing §1](HLD-testing.md#1-the-librarys-own-tests)). ([Why, with the measurements](background.md#81-why-it-is-easier-than-on-the-producer-side))
- A skip ([HLD-recovery §2](HLD-recovery.md#2-operations)) raises `mark` when it is below the skipped
  id, adds the id to `recent_ids` and leaves the position unchanged. A reset lowers `mark`, removes from
  `recent_ids` every id above it and sets the position to `NULL`.
- Rows are never deleted by the library except by the delete operation: one row per aggregate ever
  seen, never removed. No retention (§5).

## 3. `tandem_inbox_operation`

An append only audit of every operation of [HLD-recovery §2](HLD-recovery.md#2-operations): its kind,
the consumer, source, stream and aggregate (or the bulk selector), the marks before and after, the event id
for a skip, the reason, the operator, the time. It is written in the transaction of the operation.

## 4. Schema management

- Shipped as a PostgreSQL baseline script and a Liquibase changelog under `schema/postgres/`, also on
  the classpath of `tandem-inbox-jdbc`; Flyway scripts beside them. Dialects get their own folder.
- Changesets are immutable once released; evolution is additive ([HLD-api-stability](HLD-api-stability.md)).
- The library never creates or alters a table at runtime. At startup it reads the schema version in
  `tandem_inbox_meta` and fails fast when it is older than the one it needs.

## 5. Open questions

- Where the last N ids live on dialects without arrays (a JSON column on MySQL).
- Whether `source` needs more than 255 characters (`ce_source` is a URI reference).
- Retention of `tandem_inbox_operation`, or none.
- Retention of the marks. With short lived aggregates the mark table outgrows a processed messages
  table with a retention window after a few weeks (in the sixth week for orders of four events and a
  seven day retention, [benchmark of the first release](benchmark-results/2026-11-21-first-release/README.md))
  ([HLD-benchmark §2](HLD-benchmark.md#2-the-inbox-alone)). The candidate: prune the marks idle for
  longer than both the topic's retention and the producer's outbox retention, accepting the
  compromise other libraries accept: a redelivery older than that would be applied again.
  ([Why](background.md#12-data-model))
- The embedded shape's columns (increment 11): their naming convention when an entity serves several
  consumers.
