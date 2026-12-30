# Tandem: `tandem-jdbc` on MySQL, LLD

**Version:** 0.1 (draft). Nothing here is built (Q28): PostgreSQL is the only supported database.  
**Module:** `tandem-jdbc` · package `com.codingful.tandem.jdbc`  
**Companion to:** [HLD-mysql.md](HLD-mysql.md), which holds the decisions for the outbox and the inbox;
[LLD-jdbc.md](LLD-jdbc.md), the design on PostgreSQL. The inbox side is in
[its own LLD-mysql](../inbox/docs/LLD-mysql.md).

The measurements and statements of the outbox side, where they differ from PostgreSQL. The spike of HLD-mysql §8
completes it before anything is built. Everything below was **verified by experiment against MySQL 8.4.11 and
`postgres:16-alpine`**, not derived from documentation.

## 1. What actually differs

| Concern | PostgreSQL | MySQL 8.4 |
|---|---|---|
| Bucket function | computed in Java (`BucketHash`, LLD-core §4), engine-independent | same Java value (no DB hash function) |
| `SKIP LOCKED` | yes | yes (8.0+), but see §2: the locking clause alone does not carry the semantics over |
| Transaction isolation | `READ COMMITTED` (engine default) | `REPEATABLE READ` (engine default), **must be overridden**, §2 |
| `RETURNING` | yes (single CTE + `RETURNING`) | not supported → two-step claim, §3 |
| Array bind (`= ANY(?)`) | yes (`Connection.createArrayOf`) | not supported by Connector/J → generated `IN (?,?,…)` for a list of buckets, `JSON_TABLE(?)` for rows (HLD-mysql §6.3) |
| `LIMIT` inside `IN (subquery)` | yes | `ERROR 1235` → wrap in a derived table |
| Subquery over the table being updated | yes | `ERROR 1093` → same derived-table wrapping. The replay's guard (`JdbcReplayService`) already has it, and its form runs on 8.4.13 with `derived_merge=on`, the default. The wrapping works only while the optimiser materialises the derived table, so each such statement gets a test on MySQL, and `/*+ NO_MERGE(…) */` if one fails |
| Locking-clause order | `… FOR UPDATE SKIP LOCKED LIMIT n` | **reversed**: `… LIMIT n FOR UPDATE SKIP LOCKED`; the PostgreSQL order is a syntax error |
| Unique-violation detection | `SQLSTATE 23505` | `SQLSTATE 23000` + **vendor errno 1062** (23000 alone is any integrity violation) |
| `key` as a column name | legal unquoted | **reserved word** → backticks, or the statement fails to parse |
| Types | `JSONB`, `TIMESTAMPTZ`, `BIGINT GENERATED … IDENTITY` | `JSON`, `DATETIME(6)` in UTC, `BIGINT AUTO_INCREMENT`; the payload is `LONGTEXT` (HLD-mysql §4) |
| Assignments of an `UPDATE` | all read the old values | applied in order: a column read by another assignment is written last (HLD-mysql §4.7) |
| Sub-second clock | `now()` | `now()` is **second-precision**: every lease expression uses `UTC_TIMESTAMP(6)` |
| Partial indexes | yes | not supported → full index with `status` as the leading column |
| JSON round-trip | `jsonb`, keys normalised, numbers exact | `JSON` turns a decimal into a double, so the payload is not stored in it (HLD-mysql §4.2); headers, whose values are strings, are |
| Text comparison | by byte | by default without case and accents: the tables declare `utf8mb4_0900_bin` (HLD-mysql §4.1) |

## 2. The claim: isolation level is load-bearing

**Tandem has always run at `READ COMMITTED`.** It never had to say so, because that is PostgreSQL's
default and the code never sets a level. MySQL defaults to `REPEATABLE READ`, and under that default
the relay **scales negatively**.

The head-of-chain claim (LLD-jdbc §3.3) makes the optimiser choose **`PRIMARY`** as the access path, not
`idx_tandem_outbox_dispatch`, in order to satisfy `ORDER BY id LIMIT n`. (The same preference has a
cost on PostgreSQL that has nothing to do with locking, and is why v5 adds
`idx_tandem_outbox_pending_id`: see LLD-jdbc §3.3.) Under `REPEATABLE READ`
every row *examined* takes a next-key lock, whether or not it matches the `WHERE`. Measured with
one worker of four claiming a batch of 10 from buckets `{0,4}`, over 200 000 rows across 400
aggregates and B = 8:

| Isolation | Rows returned | Locks taken | Spread |
|---|---|---|---|
| `REPEATABLE READ` | 10 | **37** | **all 8 buckets**, 27 of them on rows owned by other workers |
| `READ COMMITTED` | 10 | **10** | buckets 0 and 4 only |

So under the default, bucket granularity (the property the entire worker/instance isolation rests
on) **disappears**. Throughput, same workload, 15 s per run, batch 10:

| Configuration | 1 worker | 4 workers | Scaling | Mean claim latency, 1 → 4 |
|---|---|---|---|---|
| MySQL, `REPEATABLE READ` | 345 rows/s | **216 rows/s** | **0.63×, negative** | 25.9 ms → 138.8 ms (peak 1.79 s) |
| MySQL, `READ COMMITTED` | 307 rows/s | **1 073 rows/s** | **3.49×** (87%) | 29.5 ms → 32.8 ms |
| PostgreSQL (the committed CTE claim) | 693 rows/s | **2 467 rows/s** | 3.56× (89%) | 13.8 ms → 15.2 ms |

Four workers under `REPEATABLE READ` are **37% slower than one**. `READ COMMITTED` restores
PostgreSQL-class scaling.

**The failure mode is silent.** No deadlock, no lock-wait timeout, and effectively no empty batches
(12 out of 353 cycles): the loss is pure lock *waiting*. A functional integration suite passes green
while production throughput collapses, so **the MySQL tests must assert which
rows a claim locks** (HLD-mysql §7), not just what it returns; no functional test detects a regression of this shape.

`READ COMMITTED` is also the semantically correct level here, not merely the faster one: the
head-of-chain `NOT EXISTS` must see the latest committed state of the aggregate's chain, not a
transaction-start snapshot. Weakening the level costs nothing Tandem relies on: exclusivity during
publish is carried by `status = IN_FLIGHT` plus the `locked_until` lease, never by an open
transaction (Q9).

**Mechanism:** `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` before each transaction the relay opens (HLD-mysql
§4.4). It applies to the next transaction only, so nothing is restored on a connection of the application's pool.
The application's own transactions keep their level.

**The disjoint-bucket invariant is now load-bearing and must be stated as such.** Concurrent claims
never overlap: `WorkerPool.sliceFor` shards by `bucket % workerCount == index` within an instance,
and `LEASE` gives each instance exclusive bucket ownership across instances (LLD-jdbc §3.2). Under
`READ COMMITTED` that is what keeps workers off each other's rows. It was an implicit consequence of
the design before; on MySQL it is a precondition for throughput, and a change to worker sharding
that broke it would degrade silently.

## 3. Statement-level rewrites

The claim (LLD-jdbc §3.3) becomes two statements in **one explicit transaction**, a real change from the
PostgreSQL path, where every operation runs on autocommit (Q9): `SELECT … ORDER BY id LIMIT n FOR
UPDATE SKIP LOCKED`, collect the ids, then `UPDATE … WHERE id IN (:selected_ids)`. Do *not* re-`SELECT
… WHERE locked_by=:me AND status=1` instead: it also returns prior-cycle rows still `IN_FLIGHT`,
causing double dispatch. The locking read returns the row data *before* the update, so the adapter
synthesises the post-claim state (`status`, `locked_by`, `locked_until`) onto the returned
`OutboxRecord` rather than reading it back. The run (LLD-jdbc §3.3) belongs to the claim and ports with it: the
locked heads' following rows are read in the same transaction, before the `UPDATE`, with the same stop
rule; the port, like the rest of this section, has not been measured with runs.

`BucketLeaseManager` (LLD-jdbc §3.2) is the other substantial rewrite: **four** of its statements depend on
`UPDATE … RETURNING bucket` (claim-deficit, release-excess, release-all, member prune), and two also
hit `ERROR 1235`/`ERROR 1093`. Each becomes a locking `SELECT` followed by an `UPDATE`/`DELETE` in the
same transaction.

Ten of the eleven SQL-carrying classes need dialect-specific statements: `JdbcDiscardService` is the
only one whose SQL is already portable; it still runs at `READ COMMITTED` through the common wrapper (HLD-mysql §4.4). The `tandem_meta` upserts (`JdbcBucketCountStore`, `JdbcRelayControl`,
`JdbcRelayControlSource`) map `ON CONFLICT … DO UPDATE/DO NOTHING` to
`ON DUPLICATE KEY UPDATE` / `INSERT IGNORE`, and every reference to the `key` column needs backticks.

## 4. Schema mapping

The MySQL baseline (`schema/mysql/tandem-baseline.sql`, still to be written) keeps the same table and
column names, plus what only the MySQL adapter needs: it is the same long-lived contract, evolving additively (HLD §1.4). The partial
indexes of LLD-jdbc §1.1 have no MySQL equivalent and become full indexes with **`status` as the leading column**
(`(status, bucket, id)`, `(aggregate_id, status, id)`, …). A generated-column workaround buys nothing:
MySQL indexes `NULL`s, so the "partial" index would not actually be sparser. The trade-off is real and
should be stated to operators: these indexes cover `DONE` rows too, so they grow with the whole table
between cleanup passes, unlike their PostgreSQL counterparts.

Timestamps are `DATETIME(6)` in UTC, bound and read as `LocalDateTime` (HLD-mysql §4.3), so neither the session's time
zone nor the driver's configuration can shift a lease.

Bucket seeding replaces `generate_series` with a recursive CTE (verified: seeds B = 256 rows).

## 5. Still open (Q28)

- **The claim's form.** The claim of §3 is slow when many rows are blocked, and the form that finds the heads first
  is slow when none is (HLD-mysql §6.2, with the measurements). A third form, without locks
  on the read, is still to be measured. Which one the relay uses is open.
- **The payload in the binary log**, written twice at each change of status with the server's default (HLD-mysql §6.3).
- **Gap locks at scale**: §2's measurements are single-node, B = 8, with a stored-procedure
  harness in which *neither* engine pays a JDBC round-trip. The real two-step claim pays one more
  than PostgreSQL's single CTE, so the measured MySQL/PostgreSQL throughput gap is a **lower bound**.
  Behaviour under `LEASE` with several instances is not yet measured.
- `mysql-connector-j` is GPLv2-with-FOSS-exception and must stay **test-only**, never a redistributed
  dependency (THIRD-PARTY-NOTICES stays unchanged).
