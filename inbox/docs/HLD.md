# Tandem Inbox: High-Level Design

Status: draft. Source: the design notes "Toolbox per sistemi distribuiti: oltre Tandem".

## 1. Problem

Tandem delivers each event to Kafka at least once, in order per aggregate. A consumer has the same
double write the producer had: it applies the effect in its own database and commits the offset to
Kafka, two systems. Committing after the effect reprocesses an event after a crash; committing before
it loses the event. Kafka's transactions cover only Kafka to Kafka, and no broker sees the consumer's
database.

The general principle: **the effect and the progress marker must be in the same transaction.**

## 2. Event identity

| Attribute | Header | Use |
|---|---|---|
| Producer | `ce_source` | Part of the identity. |
| Event id | `ce_id` | The outbox row id: unique per producer database, increasing, with gaps. Parsed as a `long`. |
| Aggregate | `ce_subject` | The aggregate id (also the Kafka key). |

The identity is `(ce_source, ce_id)`. `ce_seq` is not used: in Tandem it is optional.

## 3. High-water mark on `ce_id`

The consumer keeps one number per `(consumer, ce_source, aggregate_id)`: the last `ce_id` applied.

- `ce_id <= mark`: duplicate, discarded.
- `ce_id > mark`: applied, and the mark advanced in the same transaction.

The mark can live in a dedicated table or in a column of the business entity, with a conditional
update.

### 3.1 Prerequisite: serialized writers

`ce_id` grows within an aggregate only if the transactions on that aggregate commit in order. Without
that, the relay publishes `[2, 1]` (measured by Tandem's `CommitOrderReorderIT`), and the mark would
drop `1` as a duplicate, silently. The outbox `id` column must also be an identity with cache 1.

### 3.2 Diagnosing an unserialized producer

Besides the mark, the consumer keeps the last N `ce_id` applied per aggregate:

- `ce_id <= mark` and among the last N: an ordinary duplicate.
- `ce_id < mark` and not among the last N: a probable ordering violation, discarded, counted and
  reported.

It is a heuristic, the consumer-side mirror of the relay's `order_violation`: after an offset reset or
a replay, an old duplicate looks like a violation.

### 3.3 Limits

- No gap detection: ids have gaps by nature, so "no event lost" stays a guarantee of the outbox.
- A replay republishes the same `ce_id` and is discarded: it needs an explicit reset of the mark.

## 4. Contract with the application

TODO: the `handle(message, tx)` API and its three rules (all state in the library's transaction,
external effects through the outbox or an idempotency key, no transaction management in the handler);
what stays with the application (business duplicates, failing handlers, deliberate replays).

## 5. Modes

TODO: inline (default) and durable (opt-in); what the durable mode adds and costs.

## 6. Modules and ports

TODO: the ports of `tandem-inbox-core` (mark store, transaction boundary, handler) and their adapters.

## 7. Open questions

- Replay header from the relay, and a `lockedWrite()` marker the consumer can check.
- Where the mark lives by default: dedicated table or business entity column.
- The value of N for the diagnosis, and where the last N ids are stored.
