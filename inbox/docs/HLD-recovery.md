# Tandem Inbox: Recovery and Operations

Status: draft. Part of the [HLD](HLD.md); decisions only, the scenarios with examples are in
[background.md](background.md#4-recovery-scenarios). The REST Admin API and the CLI (§3) are designed in
[HLD-admin](HLD-admin.md), increment 12.

## 1. What needs no tool

- **Redelivery** (Kafka offsets moved back, the relay republishing from the outbox): the mark discards
  what was applied and applies the rest. Offsets are moved with Kafka's own tools; Tandem Inbox does
  not wrap them.
- **Restore of the consumer database**: effects and marks go back together. Moving the offsets to
  before the backup is enough.
- **Rebuilding a projection from scratch**: a new consumer name starts with no marks and applies
  everything. It is configuration, not an operation.

On RabbitMQ there are no offsets to move: see [HLD-rabbitmq §5](HLD-rabbitmq.md#5-recovery-differs).
A regression of the producer's ids does need a tool: see §4.

## 2. Operations

Every operation acts on the marks of one consumer name, never on the business state. One aggregate is
selected by `(consumer, ce_source, stream, aggregate_id)`; a bulk selector is `(consumer, ce_source)`,
optionally narrowed to one stream.

| Operation | Effect | Use |
|---|---|---|
| Get mark | The mark of an aggregate, its last N ids, its skipped ids, and the partition and offset of its last applied record. | Investigation. |
| Reset mark | Lowers the mark of one aggregate, or of every aggregate of a bulk selector, to just below a given `ce_id`; removes from the last N ids and from the skipped ids every id above that point, and clears the stored partition and offset of a mark it lowers. Never raises a mark. | Reprocessing after a handler bug, with the consumer stopped (below); a regression of the producer's ids (§4); undoing a skip, from the skipped id. |
| Skip event | Refuses one `ce_id` of an aggregate from now on: adds it to the last N ids and, when it is above the mark, to the skipped ids. Leaves the mark and the stored partition and offset unchanged, and records the skip (ids, reason, operator, time). The retrying consumer then sees an ordinary duplicate and moves on. | A poison event in inline mode; an event held by the `fail` policy on an ordering violation ([HLD §4.1](HLD.md#41-the-api)). |
| Delete marks | Removes all the marks of a consumer name. | Cleanup after a rebuild under a new name. |

- **Reprocessing runs with the consumer stopped**: stop the consumer, reset the mark, move the offsets
  back, restart. A running consumer could apply a live event above the new mark and raise it again,
  and the rewound events would then be discarded silently as redeliveries.
  ([Why](background.md#43-reprocessing-after-a-handler-bug))
- **A skip concerns one id**: the events below and above it are judged by the mark as before. A mistyped id
  therefore leaves the poison event in place, to skip again, and refuses the event with the mistyped id if
  the aggregate ever has one, as an ordinary duplicate. A reset from that id, with the consumer stopped,
  undoes it.
- Bulk operations offer a dry run that reports how many marks they would change.
- In durable mode the stored messages add: list failed messages, retry now, discard. The same shape as
  Tandem's outbox operations.

## 3. Layers

Following Tandem's layering:

1. **Java API** (`InboxAdmin`, in core, with the JDBC implementation): the operations of §2. Usable
   from the application's own endpoints and from tests.
2. **REST Admin API** (opt-in, increment 12): an OpenAPI contract written before the code, a thin layer
   over the Java API, with an audit trail ([HLD-admin §1 to §4](HLD-admin.md#1-contract-first)).
3. **CLI** (increment 12): a frontend over the REST API, never a second control path. It holds no
   database access ([HLD-admin §5](HLD-admin.md#5-the-cli)).

An operation is useful only if the problem is seen: the signals are in
[HLD-observability](HLD-observability.md).

## 4. A regression of the producer's ids

Four causes make new and different events reuse ids below the consumer's marks: a restore of the
producer's database from a backup; a failover of it to a replica with asynchronous replication, which
loses the last transactions and reuses their ids; a recreated outbox table; a reset identity sequence.
The new events are discarded.

- **How it shows up**: after a restore or a recreated table or sequence, `order_violation.count` rises
  across many aggregates of one `ce_source` at once, starting from the same moment. A failover touches
  only the aggregates written in the lost transactions: a few isolated violations, with no such
  signature.
- **Limit**: a new event whose reused id is among the last N ids of the same aggregate is classified as
  a republish: discarded and counted as a duplicate, not reported as a violation.
- **Ways out**: a bulk reset of the marks of that `(consumer, ce_source)` to just below the first
  reused id; or a new `ce_source` value on the producer, acting as an epoch, so that its events start
  with no marks.
- **The new events discarded between the regression and the reset** are then replayed from the
  producer's outbox, before any later event of the same aggregates reaches the consumer.
- **Limit**: the new events applied in the same interval, above the marks, are applied again by the replay,
  since the reset lowers every mark of the source and a new `ce_source` has none. Stopping the consumer
  before the producer writes again avoids it; otherwise the handler must set state, or its effects be undone
  first.
  ([Why](background.md#45-a-regression-of-the-producers-ids))
- The guide's runbook states all of it, and the producer's own runbook for a restore or a failover
  should name the consumers to warn.

## 5. A mark raised above the producer's ids

A record whose `ce_id` is above the producer's sequence raises the mark of its aggregate when it is
applied ([HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads)).

- **How it shows up**: ordering violations on one aggregate, or on the few aggregates the record named,
  from one moment on, with the event ids far below the mark. The mark's partition and offset point at
  the record that raised it.
- **Ways out**: the same as §4, on one aggregate. Stop the consumer, reset the mark to just below the
  first legitimate id it discarded, which removes the foreign id from the last N; then bring the
  discarded events back, by moving the offsets back on Kafka or by a replay from the producer's outbox.
  The effect of the foreign record is the application's to undo. The reset leaves nothing that refuses the
  foreign record, so skip its id too before the consumer reads it again.
- The guide's runbook states all of it ([backlog](backlog.md), item 1).

## 6. Open questions

- Skip event: whether to keep the payload of the skipped event (a dead letter table) or only its ids.
  Increment 3 keeps the ids only; the payload goes to a dead letter topic through the
  `InboxSkipRecoverer`'s delegate ([LLD-spring §8.2](LLD-spring.md#82-inboxskiprecoverer)).
- Operations on embedded marks: how the application registers where they are
  ([HLD-stores §4](HLD-stores.md#4-what-depends-on-the-store)).
- Durable mode: a definition of skip and reset of its own, since its mark means "received", not
  "applied" ([HLD-modes §3](HLD-modes.md#3-durable-opt-in-later)).
- A combined "reprocess" operation that also moves the Kafka offsets, or a runbook only.
- The CLI: its own binary for now ([HLD-admin §5](HLD-admin.md#5-the-cli)); commands added to `tandem-cli` once the
  projects share a repository stay a proposal.
