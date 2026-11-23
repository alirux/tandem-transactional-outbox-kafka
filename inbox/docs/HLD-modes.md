# Tandem Inbox: Modes

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#3-why-two-modes). The inline mode is designed (increment 1); the
parallel and durable modes are direction only, not designed yet ([HLD §6.1](HLD.md#61-roadmap-after-the-first-release)).

Three modes share the high-water mark and the handler contract ([HLD §3, §4](HLD.md)). They differ in
when the broker's progress (the Kafka offset) is committed, in how records of one partition run, and
in whether the message is stored.

## 1. Inline (default)

The message is not stored. For each record, on the consumer thread and in partition order:

1. One transaction: the conditional write of the mark, then, if the event is new, the handler.
2. Commit of the transaction.
3. Commit of the Kafka offset.

- A duplicate (the conditional write changes no row) skips the handler; its offset is committed as
  usual.
- A failing handler rolls the transaction back and the record is retried. The partition does not
  advance past it: every aggregate behind it on that partition waits.
- State: one row per aggregate ever seen, never removed
  ([HLD-data-model §5](HLD-data-model.md#5-open-questions)).

## 2. Parallel per aggregate (later)

Direction only. The message is not stored; the records of one partition run in parallel across
aggregates, in order within each aggregate.

- The committed offset is the highest continuous one; after a crash, the records completed beyond it
  come back and the marks discard them.
- A failing handler blocks only its aggregate, up to a bound on how far ahead of the committed offset
  the consumer reads.
- It needs the library to own the poll loop: it is the reason `tandem-inbox-kafka` exists
  ([HLD §5](HLD.md#5-modules-and-ports)). It comes before the durable mode.
- The partition and offset stored with each mark ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer))
  stay valid: the records of one aggregate are still applied in offset order.
  ([Why](background.md#175-what-to-consider-taking-parallelism-per-aggregate-inside-a-partition))

## 3. Durable (opt-in, later)

Direction only. The message is stored on receipt and applied later by a worker.

1. Receipt, one transaction: the conditional write of the mark, then, if the event is new, the
   message inserted in an inbox table. Commit, then commit of the Kafka offset.
2. Apply, one transaction per message: a worker takes the oldest pending message of an aggregate,
   runs the handler and marks the message done.

- Deduplication happens on receipt; the worker never sees a duplicate. **The mark means "received",
  not "applied"**.
- A failing handler blocks only its aggregate: its later messages wait, the other aggregates go on.
  Retries follow a backoff.
- State: one row per message, removed after a retention period, plus the marks.
- Kept for slow handlers and for the drain order as a strategy: per aggregate by `ce_id` by default;
  by `ce_seq` or by Lamport clock later ([HLD-tandem §2](HLD-tandem.md#2-the-projection-inbox-of-tandems-design)).

## 4. Choosing

| | Inline | Parallel per aggregate | Durable |
|---|---|---|---|
| Writes per event | The mark, with the effect | The mark, with the effect | The message on receipt, then the effect and the status |
| A failing event blocks | Its partition | Its aggregate, within the read ahead bound | Its aggregate |
| Slow handlers | Bound by the poll interval | Spread across workers, still bound by the read ahead | Decoupled from the poll loop |
| Cleanup | None: one mark per aggregate ever seen, never removed | The same | Retention of the inbox table; the marks as inline |
| Loop | Any (framework or plain) | The library's own (`tandem-inbox-kafka`) | Any, for receipt |

## 5. Open questions

- Parallel mode: the size of the worker pool, the read ahead bound, the behaviour on rebalance.
- Durable mode: how workers claim aggregates, the retry policy, the retention period.
- Durable mode: the stored payloads are personal data where the events carry it; stored as received
  (still encrypted where the producer encrypted it), with a mandatory retention and a deletion by subject
  ([HLD-trust §3](HLD-trust.md#3-personal-data-the-inbox-holds)).
- Durable mode as the acceptance of commands: accept (deduplicate and store) in the listener's
  transaction, execute later, in order per key; a use case for its design ([backlog](backlog.md), item 22).
- Durable mode: what the skip and reset operations mean when the mark is "received"
  ([HLD-recovery §5](HLD-recovery.md#6-open-questions)).
