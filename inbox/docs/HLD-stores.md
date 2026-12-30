# Tandem Inbox: Stores

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#8-stores). Relational stores with the separate shape are designed; the
embedded shape and the stores beyond relational are direction only, not designed yet
([HLD §6.1](HLD.md#61-roadmap-after-the-first-release)).

## 1. The store is the application's

The mark lives in the store that holds the effect, and is written atomically with it
([HLD §1](HLD.md#1-goal)). Tandem Inbox therefore supports a store only as the place of the
application's own state: never the mark in one store and the effect in another.

A store qualifies when it offers:

1. a conditional write on the mark (apply only if the new id is higher), atomic with the effect;
2. a durable commit, before the broker's progress is committed.

The inline mode needs nothing else: no `SKIP LOCKED`, no claim, no lease.

## 2. Two shapes of mark

| Shape | Where the mark is | Needs | Who writes the mark |
|---|---|---|---|
| **Separate** (default where available) | Its own record per `(consumer, ce_source, stream, aggregate_id)`. | A transaction across records. | The library, before the handler. |
| **Embedded** (later, direction only) | A field of the aggregate's own record, keyed by consumer name, `ce_source` and stream. | An atomic conditional write on one record. | The application, in its own write, with a condition the library supplies. |

- **The core port and the handler contract are designed on the separate shape only.** The embedded
  shape is a distinct, later API, with the document and key value stores (increment 11); it does not
  constrain increment 1. ([Why](background.md#83-why-two-shapes))
- The separate shape keeps the handler free of any inbox detail; the embedded shape costs one write
  instead of two, and is the only one available on stores without multi record transactions.
- The embedded shape requires the effect of an event to fall on the aggregate's record. Effects on
  other records need the separate shape.

## 3. Supported stores

| Store | Shapes | Module | Increment |
|---|---|---|---|
| PostgreSQL | Separate; embedded later | `tandem-inbox-jdbc` | 1; embedded 11 |
| MySQL 8.4, then Oracle and SQL Server | Separate; embedded later | `tandem-inbox-jdbc` (dialects) | 7; embedded 11 |
| MongoDB | Separate (replica set transactions), embedded | `tandem-inbox-mongodb` | 11 |
| DynamoDB | Separate (`TransactWriteItems`), embedded (condition expression) | `tandem-inbox-dynamodb` | 11 |
| Cassandra | Embedded only (lightweight transactions within a partition) | | Out of scope for now |
| Redis and caches | | | Not supported: not the store of record of the effect |

- MySQL is designed for the outbox and the inbox together, in
  [HLD-mysql](../../docs/HLD-mysql.md) of the outbox's documents; the inbox's statements and schema are in
  [LLD-mysql](LLD-mysql.md). Built for the inbox, from 0.2; Oracle and SQL Server are not started.
- Relational dialects differ in the upsert of a new mark, in whether that upsert locks a row it did
  not change ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)), and in how the last N ids
  and the skipped ids are stored. Each dialect's LLD establishes the three, with the concurrency tests of PostgreSQL.
- The diagnosis of [HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer) keeps its last N ids,
  partition and offset beside the mark, in either shape; the skipped ids sit there too, and the conditional
  write refuses them.

## 4. What depends on the store

- **Operations** ([HLD-recovery §2](HLD-recovery.md#2-operations)): get, reset and skip on one
  aggregate work on every store. Bulk operations over a `(consumer, ce_source)` need a query by those
  fields: native on relational and MongoDB, an index the application declares on DynamoDB. With the
  embedded shape the application registers where its marks are.
- **Durable mode** ([HLD-modes §3](HLD-modes.md#3-durable-opt-in-later)): its workers claim messages
  concurrently, which needs `SKIP LOCKED` or an equivalent. Relational stores only.
- **Frameworks**: the transaction join uses the framework's transaction for that store. On Spring
  ([HLD-spring](HLD-spring.md)), the store's transaction manager (`DataSourceTransactionManager`,
  `JpaTransactionManager`, `MongoTransactionManager`); on Quarkus ([HLD-quarkus](HLD-quarkus.md)),
  JTA with the Agroal `DataSource`. A store without one (DynamoDB) gets the plain tier only.

## 5. Open questions

- The embedded shape's API, designed with increment 11: the exact form of the condition the library
  supplies, per store, and how the application registers where its marks are.
