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
| `mark` | `BIGINT NOT NULL` | The highest event id applied. When the aggregate has only skipped events, the starting value below. |
| `recent_ids` | `BIGINT[] NOT NULL` | The last N ids applied or skipped, newest first, for the diagnosis of [HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer). |
| `skipped_ids` | `BIGINT[] NULL` | The ids skipped above the mark, ascending; `NULL` when there is none. An id the mark has passed since may stay in the column until the next skip, and is never read as skipped (below). |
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
  `INSERT ... ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE SET ... WHERE tandem_inbox_mark.mark < excluded.mark`
  and the id is not among `skipped_ids`.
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
- A skip ([HLD-recovery §2](HLD-recovery.md#2-operations)) never changes `mark` or the position. It adds the
  id to `recent_ids` and, when it is above the mark, to `skipped_ids`, from which it drops the ids the mark
  has passed.
- A skip of an aggregate with no row inserts one at the **starting value**, which stands for "nothing applied":
  0, below every id of an outbox, or the skipped id less one when that id is 0 or negative, which only a custom
  envelope reader yields. The skipped id is then above the mark whatever its value, and the ids after it are
  applied. **Limit**: a foreign id above 0, skipped before the first event of an aggregate whose real ids are 0
  or negative, puts the mark at 0, and those events are reported as ordering violations.
- `skipped_ids` is a column of its own and not the last N ids, because those are a window: once N more ids
  had entered it, a skipped event read again would be applied.
  ([Why](background.md#46-a-mark-raised-above-the-producers-ids))
- **The skipped ids of an aggregate are those above its mark**, whatever the column still holds: the library
  leaves out the others when it reads the row, so the Java API, the REST API and the CLI show the same list.
  Once the mark has passed a skipped id, that id is below the mark like an applied one, and the window
  alone tells its republish from an ordering violation.
- `skipped_ids` has no maximum: dropping an id would let its event be applied. It grows only while an
  aggregate has events skipped above its mark, and only a skip and a reset write it, so a new event pays the
  comparison and no cleanup.
- **Limit**: when every event of an aggregate fails and `InboxSkipRecoverer` skips them all, the list grows by
  one id per event, and each skip rewrites it whole. Measured inside PostgreSQL 18 on a laptop: with 1,000 ids a
  skip takes 1.4 ms and a new event 0.1 ms; with 10,000, 13 ms and 0.4 ms; with 100,000, 131 ms and 3 ms.
  `tandem.inbox.skipped` counts the skips: a steady rise is a handler to fix, not events to pass over. The first
  skip after an event is applied drops the ids the mark has passed.
- A reset lowers `mark` when it is above the new value, and then sets the position to `NULL`; it removes from
  `recent_ids` and `skipped_ids` every id above the new value. A mark already at or below the new value stays,
  with its position: the reset then only undoes the skips above it.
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

- Where the last N ids and the skipped ids live on dialects without arrays. On MySQL, a JSON column
  ([HLD-mysql §5.3](../../docs/HLD-mysql.md#53-the-mark-table)).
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
