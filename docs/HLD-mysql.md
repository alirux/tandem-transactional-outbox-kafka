# Tandem: MySQL Support, Outbox and Inbox

**Version:** 0.1  
**Status:** Draft. The inbox's side is built, from Tandem Inbox 0.2; the outbox's is not, and PostgreSQL is its only
supported database. The decisions are confirmed; two points of the outbox are open until the spike (§9).  
**Companion to:** [HLD.md](HLD.md) §5.4; [LLD-mysql.md](LLD-mysql.md) (outbox);
[inbox LLD-mysql](../inbox/docs/LLD-mysql.md);
[inbox HLD-stores](../inbox/docs/HLD-stores.md) §3; [inbox HLD-data-model](../inbox/docs/HLD-data-model.md) §5

This note decides how the outbox and the inbox support MySQL: which version, what the schema looks like, which
guarantees need another mechanism than on PostgreSQL, and in which order the work is done.

---

## 1. Summary

- **One HLD for both sides, then one MySQL LLD per side.** Five decisions (text comparison, time,
  isolation, engine detection, supported version) are the same on both sides and must not drift. The SQL is not
  shared, and goes to [LLD-mysql.md](LLD-mysql.md) for the outbox and to
  [the inbox LLD-mysql](../inbox/docs/LLD-mysql.md).
- **No new module.** MySQL is a second engine inside `tandem-jdbc` and `tandem-inbox-jdbc`, detected from the
  connection. No new dependency, no new property, no change for a PostgreSQL user.
- **It is not a translation of the SQL.** Written with MySQL's defaults, the same design loses events, applies an
  effect twice or changes an amount in a payload, in each case without an error (§3).
- **The two sides are independent**: a service may use the inbox on MySQL while its producers run the outbox on
  PostgreSQL. The published message does not change.
- **The inbox comes first**: it is the smaller step and has no open performance question. **The outbox has one**, the
  claim (§6.2): a planned spike settles it, and the rest of that side is built only if the spike succeeds.

## 2. Scope

| In | Out |
|---|---|
| MySQL 8.4 and, for the inbox, 9.7 (both LTS), InnoDB | MySQL before 8.4, 8.0 included (below) |
| Outbox: write side, relay (`SINGLE` and `LEASE`), Admin API, cleanup, replay | MariaDB: another engine, not a variant (below) |
| Inbox: marks, operations, Admin API | The post-commit wakeup: MySQL has no `LISTEN`/`NOTIFY` |
| Row-based binary log, the default | Statement-based binary log, which refuses writes at `READ COMMITTED` |
| | Group replication with several writers, Vitess and other sharded or proxied engines |

**Only long-term support lines are supported: 8.4 and 9.7 for the inbox, 8.4 for the outbox.** Each version is a set
of query plans to verify, which matters because the plan decides which rows a claim locks (§3). The outbox adds 9.7
once its claim is verified there. **An older server is refused at the first use**, with a message that names the
version required. MySQL 8.0 no longer gets community fixes; a service still on it upgrades first.

**Any other newer version is neither supported nor refused**: the library logs a `WARN` with the version found. It
becomes supported when the same suites run on it in CI.

**MariaDB is refused at the first use**, with a message that says so. It has its own collations and its own JSON
type, on which the decisions of §4 rest, and nothing here was tested on it. Running on it by accident would put
the guarantees of §3 in doubt.

## 3. What breaks silently

Each of these was reproduced on MySQL 8.4.13 with default settings. None raises an error, so a
functional test suite translated from PostgreSQL would pass.

| MySQL default | What happens | Decision |
|---|---|---|
| Text compares without case or accents (`utf8mb4_0900_ai_ci`): `'Order-1' = 'order-1'`, `'e' = 'é'` | **Inbox**: two aggregates share one mark, and the events of one are discarded as duplicates: lost effects. **Outbox**: they share one chain and one `UNIQUE (aggregate_id, seq)` | §4.1 |
| `utf8mb4_bin` ignores trailing spaces: `'a' = 'a '` | The same, for ids that differ by a space | §4.1 |
| The `JSON` type keeps a decimal as a double: `1234567890123456.78` reads back as `1.234567890123457e15` | **The published payload is not what the application wrote.** PostgreSQL's `jsonb` keeps the exact value. It takes more than 15 significant digits, or an integer beyond 64 bits: an ordinary amount is not altered | §4.2 |
| The driver counts rows found, not rows changed: `ON DUPLICATE KEY UPDATE` returns 1 for a new row **and** for a duplicate that changed nothing | **Inbox**: a duplicate read as an insert applies the effect twice | §5.1 |
| `REPEATABLE READ`: a plain read fixes the transaction's snapshot | **Inbox**: a consumer that waited for another one's mark then runs its handler without seeing that one's effects | §5.2 |
| `REPEATABLE READ`: a locking scan locks every row it examines | **Outbox**: four relay workers are slower than one | §4.4 |
| `GET_LOCK` belongs to the session and survives the commit | **Outbox**: used for `lockedWrite()`, it would stay held on a pooled connection | §6.1 |
| `NOW()` has whole seconds and is fixed per statement, not per transaction | Leases round; two statements of one transaction no longer share a time | §4.3 |
| `UPDATE` applies its assignments in order, and those after one see its new value; PostgreSQL reads the old ones | **Inbox**: the bulk reset, translated, keeps the partition and the offset it should clear. **Outbox**: the reclaim of an expired lease sets a row to `FAILED` one attempt too early | §4.7 |
| A column default of `CURRENT_TIMESTAMP(6)` is the session's local time | `created_at` and the time of an operation differ from UTC: a wrong lag, a wrong cleanup, a skip no longer matched to its mark | §4.3 |
| The binary log holds the whole row, before and after, at each `UPDATE` (`binlog_row_image=FULL`) | **Outbox**: each change of status writes the payload twice more: 128 KB for a payload of 64 KB, at least two changes per event | §6.3 |
| `TRUNCATE` restarts `AUTO_INCREMENT` from 1 | Event ids go back, and an inbox discards the new events as already applied | Stated in the guide: never truncate `tandem_outbox` |

Two more fail loudly:

- **The primary key of `tandem_inbox_mark` does not fit.** Four `VARCHAR(255)` in `utf8mb4` need 4,080 bytes, and
  InnoDB's limit is 3,072 (error 1071). See §5.3.
- `key` is a reserved word and `TEXT` cannot be a primary key: `tandem_meta` and `tandem_inbox_meta` use a quoted
  `` `key` VARCHAR(255) ``.

`AUTO_INCREMENT` itself is safe: after deleting every row and restarting the server, the next id
continues. The inbox relies on that.

## 4. Decisions common to both sides

### 4.1 Text compares byte by byte

Every Tandem table declares `CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`, whatever the database's default is.
It is the only collation of MySQL that distinguishes case, accents and trailing spaces, as PostgreSQL does. The source and
the stream of the inbox are the exception (§5.3).

An application that creates the tables with its own tool can lose the clause, and nothing would then fail. **The
library therefore reads the collation of the key columns once, and refuses any other than the declared one.**

- The relay, the operations and the Admin API read it at their first use, in a transaction of their own.
- On the application's transaction (the outbox insert, the inbox's mark) the check runs **after** the first write: at
  `REPEATABLE READ` a read of `information_schema` fixes the snapshot like any other read (§5.2).
- The query is limited to the current database (`TABLE_SCHEMA = DATABASE()`).

### 4.2 The payload is text

`payload` is `LONGTEXT NOT NULL CHECK (JSON_VALID(payload))`. A payload that is not JSON is refused as on
PostgreSQL, and one that is keeps its exact text: digits, key order, spaces.

- Consumers see the same JSON value as with PostgreSQL. The bytes differ, since `jsonb` rewrites them, and no
  contract promises them.
- `headers` stays `JSON`: its values are strings, which the type keeps exactly.
- `JSON_VALID` is evaluated again by an `UPDATE` that does not touch the payload, when the binary log holds whole rows:
  50 to 70% more time per statement with payloads of 16 and 64 KB, and nothing measurable with
  `binlog_row_image=MINIMAL`. The spike measures it with the rest (§6.3).
- The limit on a message is `max_allowed_packet` (64 MB by default), beyond Kafka's own.

### 4.3 Time is UTC, in microseconds, and independent of the connection

- Columns are `DATETIME(6)` and hold UTC. SQL uses `UTC_TIMESTAMP(6)`, never `NOW()`, and never
  `SYSDATE(6)`, which is local time.
- A column default is the expression `(UTC_TIMESTAMP(6))`, with its parentheses, never `CURRENT_TIMESTAMP(6)`.
- The adapter binds and reads `LocalDateTime` and treats it as UTC. The driver then converts nothing, so
  the result does not depend on the session's time zone or on the application's JDBC URL.
- Microseconds are needed, not only preferred: a lease's expiry identifies the claim that stamped it, and every
  outcome is fenced to it (LLD-jdbc §3.4.2).
- Where one transaction must stamp the same time twice (the inbox's skip, whose record is matched to its mark by
  time), the adapter reads it once and binds it in both, instead of leaving one to the column default.

Rejected: `TIMESTAMP(6)`, converted through the session's time zone and limited to 2038.

### 4.4 `READ COMMITTED` for the transactions Tandem opens

The relay, the operations and the Admin API of the outbox run at `READ COMMITTED`, which they already have on
PostgreSQL. The adapter issues `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` before each of its transactions: it
applies to the next transaction only, so there is nothing to restore on a connection of the application's pool.

- **An operation of more than one statement always opens a transaction.** With autocommit on, the level covers one
  statement only, and the next one would silently run at the server's default. Several operations of today run their
  statements under the pool's autocommit (the heartbeat of the bucket leases, the relay's control state), and
  on MySQL they move to an explicit transaction.
- The statement comes first: inside an open transaction it is an error (1568).
- It costs one round trip, plus those that turn autocommit off, commit and turn it on again where the pool has it on.

Rejected: `Connection.setTransactionIsolation`, which changes the session and must be undone; asking the operator
to configure the server, where a deployment that forgets does not fail but slows down.

**The transactions of the application keep the application's level.** The outbox insert and the inbox's mark run
inside them, normally at `REPEATABLE READ`, and must be correct there (§5.2, §6.1).

### 4.5 The engine is detected

- Each adapter reads the product name and version from the connection's metadata at its first use, once. Constructors
  keep doing no I/O, and no public signature changes.
- MySQL 8.4 or newer selects the MySQL statements; an older MySQL, and MariaDB also behind MySQL's driver, are
  refused (§2); anything else is treated as PostgreSQL, as today.
- **The seam is at the level of the operation, not of the SQL text**: "claim these buckets", "advance this mark". A
  claim is one statement on PostgreSQL and several on MySQL, so a set of interchangeable strings cannot express it.
  The seam is package private: an engine is not an extension point.

Rejected: *a separate module per engine*, which would duplicate the relay's orchestration or force its internals
public, and add an artifact to choose; *a `tandem.dialect` property*, one more setting that can only be right or
wrong.

### 4.6 Schema

- `schema/mysql/` and `inbox/schema/mysql/`, laid out as their PostgreSQL siblings: Liquibase changelog, generated
  baseline, the same gates on shipped changesets.
- The first MySQL changelog is **one baseline with the current schema**, not a replay of the PostgreSQL history.
  The tables and columns of the PostgreSQL schema keep their names, and MySQL adds what only its adapter needs, such as
  `write_token` (§5.1); from there every change adds a changeset to both engines.
- The inbox's `schema_version` has the same meaning on both engines: the MySQL baseline starts at the number of the
  PostgreSQL schema it mirrors.

### 4.7 An assignment that reads a column comes before the one that changes it

MySQL applies the assignments of an `UPDATE`, and of `ON DUPLICATE KEY UPDATE`, from left to right. Every statement
that both reads and writes a column is therefore written with that column last, and gets a test that fails when the
order changes: the inbox's upsert and bulk reset (`mark`), the outbox's transitions that count an attempt
(`attempts`).

## 5. Inbox

### 5.1 The conditional write

One `INSERT ... ON DUPLICATE KEY UPDATE` in the caller's transaction, as on PostgreSQL. It has no `WHERE`, so each
column is set to `IF(<the id is above the mark and not skipped>, new, old)`. **`mark` is assigned last** (§4.7).

The count of rows says which case happened, except one:

| Case | Default driver | `useAffectedRows=true` |
|---|---|---|
| Mark advanced (the normal case) | 2 | 2 |
| First event of the aggregate | 1 | 1 |
| Duplicate, or a skipped id | **1** | 0 |

Each write therefore carries a random token, stored in a column of the row (`write_token BINARY(16)`) only when it
advances the mark. The write also reports whether it created the row, through `LAST_INSERT_ID(x)`, which comes back with
the count. A count of 2, or a row just created, is `ADVANCED`, with no further statement. Otherwise the store reads the
row with `FOR UPDATE`: another token means a duplicate, already read and locked for the diagnosis, and its own token
means a first event whose report was lost on the way. **A new event costs one statement, a duplicate two.**

Verified with 8 threads racing 6,000 deliveries of 2,000 events, with random rollbacks, at both isolation levels: 2,000
effects, none twice, ids ascending in every aggregate, every mark equal to the last effect.

Rejected:

- *`UPDATE`, then `INSERT` when no row matched*: at `REPEATABLE READ` the update locks the gap where the row would
  be, and new aggregates deadlock each other (48 deadlocks in 1,860 first events with 8 threads, none with the
  upsert).
- *Read, decide in Java, then write*: a second statement for every event, and a plain read breaks §5.2.
- *Requiring `useAffectedRows=true`*: it is in the application's URL, changes the result of the application's own
  updates, and forgetting it applies effects twice.

### 5.2 Isolation

The mark is written before any plain read of Tandem, so when a consumer waits for another one, the snapshot its
handler reads from is taken after the wait.

**The schema check of the first use follows the same rule, so it cannot run before the write** as it does on PostgreSQL
(inbox LLD-jdbc §3). What the application sees stays the same, an `IllegalStateException` before its handler runs:

- the write succeeds: the check runs right after it, and a schema it refuses fails the call, so the caller's
  transaction rolls back;
- the write fails for a missing table or column (SQL state class 42) and the schema was not checked yet: the check runs
  then, and its error replaces the one of the write. On MySQL a failed statement leaves the transaction usable.

A limit remains, stated in the guide: at `REPEATABLE READ`, if the application reads any table **before** calling
the inbox in the same transaction, its handler may work on a state older than the mark. On PostgreSQL the same race ends in
an error and a retry. The rule for the application is to call the inbox first, which is safe at both levels and needs no
setting. Where a read must come first, that transaction runs at `READ COMMITTED`; the level of the pool, which the rest of
the application shares, is the last choice.

A deadlock (1213) rolls the transaction back and is a failed attempt, retried like any other. The race of §5.1
gave 3 to 9 of them in 6,000 deliveries.

### 5.3 The mark table

- **`source` and `stream` are `CHARACTER SET latin1 COLLATE latin1_bin`**, one byte per character; `consumer` and
  `aggregate_id` stay `utf8mb4` and accept any text. The primary key keeps its columns, their length and their order
  and takes 2,550 bytes of the 3,072 allowed, so the bulk operations still use its prefix.
- The two columns are the ones least likely to need more: a topic name is ASCII by Kafka's rules, and `ce_source` is
  a URI reference, ASCII by its RFC. Western European letters (`qualità`, `Señor`, `€`) are accepted too; other
  alphabets are not.
- **The adapter checks both values before any statement**, and refuses, naming the field, a character outside the
  column's set and a trailing space. The database alone is not enough: without strict mode it stores `?` in place of
  each such character, and `latin1_bin` ignores trailing spaces. Either way two producers or streams could share a
  mark, and the events of one be discarded as duplicates. The check covers the filters of the operations and of the Admin
  API too: comparing the column with a value outside its set is an error (1267).
- The set is the one MySQL calls `latin1`, which is **`windows-1252`** and not ISO-8859-1: the check in Java uses that
  charset, or it would refuse `€` and `Š`.
- `tandem_inbox_operation` declares its `source` and `stream` the same way: the summary joins the two tables, and
  different types would compare trailing spaces differently.
- `recent_ids` and `skipped_ids` are `JSON` arrays of integers, which the type keeps exactly up to 64 bits. The
  window is `JSON_EXTRACT(..., '$[0 to N-1]')`.
- Two results are `NULL` where PostgreSQL gives a value, and need a guard: that extraction on an empty array, and a
  search in `skipped_ids` when the column is `NULL`.
- The skip locks the row and computes the arrays in Java. The reset, of one aggregate or of many, filters them in SQL
  with `JSON_TABLE`, in one statement as on PostgreSQL. `JSON_ARRAYAGG` promises no order, so its
  order is guaranteed another way (LLD), not with `GROUP_CONCAT`, which cuts its result at 1,024 bytes by default.

Rejected, for `source` and `stream`:

- *`utf8mb4`*, for both or for one of them: the key exceeds the limit;
- *`ascii`*: the same size and the same trailing spaces as `latin1`, and it accepts less;
- *`cp1250` or `latin2`*: they accept Polish, Czech and Hungarian, and refuse `qualità` and `Señor`;
- *`ucs2`*: two bytes per character, so the key fits and almost every alphabet is accepted, but MySQL 8.4 declares it
  deprecated and to be removed, which would force a migration of this table's primary key;
- *`VARBINARY`*: it accepts any text, but shows as hexadecimal to an operator.

Rejected, for the whole key: *a hash of the four columns*, which accepts any text but needs a second index for the bulk
operations and hides the key from an operator; *shorter columns*, since an aggregate id must be as long as the
outbox's.

## 6. Outbox

### 6.1 Write side

- The insert is the same statement without the `jsonb` casts. A duplicate `(aggregate_id, seq)` is vendor code 1062,
  not a SQLSTATE of its own.
- **`lockedWrite()` is not in the first version**: it is refused with a clear message. An application that needs its
  writers serialized locks the row of its own aggregate, as the guide already describes. Adding it later breaks nobody.
- `Wakeup.PG_NOTIFY` is refused with a clear message. Discovery is by polling, with the existing backoff. Latency is
  therefore bound by the poll interval, and the guide says so.

Rejected for `lockedWrite()`:

- *`GET_LOCK`* (§3);
- *a table with one row per aggregate, locked by an upsert*: it is never emptied, and when the first write of a new
  aggregate rolls back while others wait for it, some of those fail with a deadlock, inside the application's own
  transaction (444 of 2,000 in a test made to provoke it, 8 threads on the same new aggregate with 30% rollbacks; none
  without rollbacks);
- *a fixed set of lock rows chosen by hash*, where two aggregates may share a row, so a caller that locks in aggregate
  id order could still deadlock.

### 6.2 The claim

The guarantees do not change: only the head of each aggregate's chain is claimed, with the rows that follow it, and
exclusivity during the publish is `IN_FLIGHT` plus the lease. The claim becomes a transaction of a few
statements: find the heads, lock them with `SKIP LOCKED`, read their runs, stamp the lease. It returns the rows it
read, with the lease it wrote.

Three PostgreSQL techniques do not carry over:

- a comparison of pairs, `(aggregate_id, id) < (?, ?)`, does not use an index: the head gate becomes one probe per
  status on `(aggregate_id, status, id)`;
- there are no partial indexes: `status` leads each index, which then also holds the delivered rows until cleanup;
- a locking scan locks each row before the gate rejects it, which costs most when many rows are blocked.

Measured on a laptop, both databases in Docker, one claim of 100 rows, median. **Indicative only**: MySQL ran with its
default 128 MB buffer pool, and runs differed by up to a factor of two.

| Outbox | PostgreSQL 16 | MySQL 8.4, gate while locking | MySQL 8.4, heads first |
|---|---|---|---|
| 500 rows, 200,000 delivered | 14 ms | 33 ms | 17 ms |
| 60,000 rows of 5,000 aggregates, none blocked | 8 ms | 10 ms | 15 ms |
| 60,000 rows behind 1,400 waiting heads | 42 ms | **444 ms** | 42 ms |
| One aggregate with 50,000 rows, runs of 16 | 414 ms | **2,010 ms** | 40 ms |

*Gate while locking* is the PostgreSQL claim translated. *Heads first* looks at the oldest rows, and when they give
too few heads takes the first unfinished row of every aggregate from the index, all without locks; it then locks
only the chosen ids and checks their status again.

Throughput, claims of 10 rows, 100,000 rows of 400 aggregates pending:

| | 1 worker | 4 workers |
|---|---|---|
| PostgreSQL 16 | 1,332 rows/s | 3,932 rows/s |
| MySQL, gate while locking, `REPEATABLE READ` | 938 rows/s | **289 rows/s** |
| MySQL, gate while locking, `READ COMMITTED` | 1,232 rows/s | 2,588 rows/s |
| MySQL, heads first, `READ COMMITTED` | 240 to 542 rows/s | 930 to 1,060 rows/s |

So **neither form is enough alone**: the first is right while the relay keeps up, the second when many rows are
blocked. PostgreSQL's claim already has two forms for a similar reason (LLD-jdbc §3.3).

**A third form, not measured yet, may avoid the choice**: read the candidates without any lock, then take them with one
conditional `UPDATE` on their ids, their status and their lease. Workers own disjoint buckets, so they
normally do not compete for a row; where they overlap, the condition lets only one of them win. Three points decide
whether it is correct:

- the update must take a run whole or not at all: when it changes fewer rows than expected, the claim rolls back;
- the head of a chain is chosen from a read without locks, so a replay that reopens an earlier row in between must
  not let a later one be published first;
- the update waits for a locked row where `SKIP LOCKED` passes over it, so one slow transaction can hold a worker, and may
  deadlock with it: the relay marks rows done and claims in the same transaction, so it already holds locks.

**Which form the relay uses, or how it chooses between two, is the open question of this port.** The spike of §8
answers it, together with the rows put off during a partial outage, which were not measured.

### 6.3 The rest of the relay

- Statements that take arrays (mark done, release, put off, wake) join `JSON_TABLE(?)`, one bound value whatever the
  number of rows. Verified with ids; pairing each id with its lease is still to be verified. The ids are bound in
  ascending order, so that concurrent statements lock in the same order. A list of buckets stays an `IN (?, ?, ...)`.
- What returns rows on PostgreSQL (put off) or locks before it writes (wake) becomes a transaction of two statements.
- **The payload in the binary log**: with the server's default each change of status logs it twice. In a first
  measurement `binlog_row_image=MINIMAL` made the update of rows with a 64 KB payload 5 times faster. It is a
  setting of the server, which the library cannot change and which other readers of the log may need as it is. The spike
  measures the whole path with payloads of 4 to 64 KB, and compares the recommendation of that setting with a payload in a
  table of its own.
- `BucketLeaseManager` and the cleanup lock with a `SELECT ... SKIP LOCKED`, then write by key. The upserts
  of `tandem_meta` become `ON DUPLICATE KEY UPDATE`.
- **Disjoint buckets between workers are now needed for throughput**, not only for order. A change to the
  sharding that broke that would slow MySQL down without an error.

## 7. Modules, tests, distribution

- **No new dependency for the client.** `mysql-connector-j` is GPLv2 with the Universal FOSS Exception: test scope
  only, never redistributed by a library.
- **The behaviour suites run on both engines**: one abstract suite per adapter, two containers. MySQL runs on 8.4
  in every build; on 9.7 a job of the inbox's CI runs its MySQL suites alone. The new
  tasks take a slot of `dockerSlots`.
- **Locks are asserted, not timed**: a test reads `performance_schema.data_locks` and requires that a claim holds
  locks on the claimed rows only. It is exact, and fails on the regression of §4.4, which a functional test cannot see. A
  throughput threshold would fail at random in CI.
- Each row of §3 gets a test: ids that differ by case, accent and trailing space; an exact decimal; a duplicate with
  both values of `useAffectedRows`; a session time zone that is not UTC; the last attempt before `FAILED`.
- `tandem-test` and `tandem-inbox-test` gain a MySQL container beside the present one, without adding its driver to
  who uses PostgreSQL.
- **The relay image and the inbox admin server come last.** LLD-relay §9 plans one image with a driver per engine;
  distributing Connector/J in it needs a check of its license first.
- The write-side SDKs in other languages stay PostgreSQL only until this port is released.

## 8. Order of work

| # | Step | Size | Done when |
|---|---|---|---|
| 1 | **Inbox**: its LLD-mysql, engine seam, schema, both stores, tests, guide | M | `tandem-inbox-jdbc` passes its suites on both engines |
| 2 | **Claim spike**, code thrown away: the three forms of §6.2, a partial outage, a hot aggregate, a long transaction left open, several `LEASE` instances, payloads of 4 to 64 KB with both settings of the binary log, an index on an expression that separates the rows put off | S/M | The claim is specified in LLD-mysql with measurements, or the outbox side is dropped |
| 3 | **Outbox**, only if step 2 succeeds: LLD-mysql completed, seam, schema, write side, relay, Admin API, tests, guide, a benchmark scenario | L | `tandem-jdbc` passes its suites on both engines, and a published run compares them |
| 4 | Relay image, inbox admin server, SDKs | S each | Decided one by one, on request |

Each side is released when it is ready, in a minor version. Until the inbox is, every public text keeps saying that
PostgreSQL is the only supported database. From then until step 3 is released, it says that **Tandem Inbox supports
MySQL 8.4 and 9.7 and the outbox requires PostgreSQL**, never that Tandem supports MySQL. In that period the
inbox on MySQL serves consumers whose events come from an outbox on PostgreSQL, or from another producer that meets the inbox's
prerequisites.

**The cost that stays** is not the port but every later change of the claim, which must be designed and measured
twice. It is weighed after the spike, before step 3 starts, and it is a reason for the inbox, whose single
conditional write rarely changes, to go first.

## 9. State of the decisions

Confirmed:

- The order of work: the inbox first, then the claim spike, and the outbox only if the spike succeeds (§8).
- The LTS lines as the only supported versions, 8.4 and, for the inbox, 9.7: an older one refused at the
  first use, any other newer one accepted with a `WARN` (§2).
- `latin1` for the source and the stream of the inbox; the consumer name and the aggregate id accept any text (§5.3).
- `payload` as `LONGTEXT` on MySQL, which publishes the original text where PostgreSQL publishes a rewritten one
  (§4.2).
- `lockedWrite()` refused on MySQL in the first version (§6.1).

Open until the spike, for the outbox only: the form of the claim (§6.2) and where the payload is stored, given its
cost in the binary log (§6.3).
