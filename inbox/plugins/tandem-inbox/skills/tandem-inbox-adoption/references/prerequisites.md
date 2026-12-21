<!-- Generated from guide/prerequisites.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Prerequisites

The mark is one number per aggregate. It is sound only when four things hold outside the library. This
page lists them and what to do about each. None of them can be checked for you at startup.

!!! question "The question this page answers"
    **What must be true of the producer and of my consumer for exactly-once effects to hold?**

## 1. Serialized writers on the producer

The ids of one aggregate must grow in the order the events were committed. That needs the writes on
one aggregate to be serialized:

- Write events with Tandem's `lockedWrite()`, or flush explicitly on the aggregate root before the
  event is written, so two transactions never write events of the same aggregate at once.
- The outbox `id` column must be an **identity with cache 1**. A larger cache lets two sessions hand
  out ids out of commit order.

If the producer does not serialize its writers, a later event can commit with a lower id than an
earlier one. The consumer then discards it as a duplicate. The library detects the pattern and reports
it as an [ordering violation](https://tandem-inbox.readthedocs.io/en/latest/errors/#4-ordering-violations), but the event is not applied.

This is the producer team's setting. Ask for it in writing.

## 2. The producer's ids never go back

New events must always carry ids above the marks you hold. Four causes break that:

- a restore of the producer's database from a backup;
- a failover to a replica that lost its last transactions (asynchronous replication);
- a recreated outbox table;
- a reset identity sequence.

New events then reuse ids below your marks and are discarded. Most show up as ordering violations,
across many aggregates of one `ce_source` at once after a restore or a recreated table. A reused id
that is among the last ids kept for the same aggregate is classified as a republish and is lost
**without an alert**: it counts in `tandem.inbox.duplicates`, among the harmless ones.

What to do:

- Make the producer's restore and failover runbooks name its consumers, so you are warned before it
  happens.
- Stop your consumers before the restored producer writes again: events applied after the restore are applied
  a second time by the recovery.
- With your consumers stopped, reset the marks of the affected `ce_source` with `InboxAdmin` and replay
  the discarded events from the producer's outbox: the
  [runbook](https://tandem-inbox.readthedocs.io/en/latest/recovery/#7-runbook-the-producers-ids-went-back) has the steps.

## 3. One consumer at a time per aggregate

The events of an aggregate must reach one consumer at a time, in order.

- Use an ordinary Kafka **consumer group**. A partition goes to one member at a time, and the producer
  keys events by aggregate, so an aggregate stays on one partition.
- **Add partitions to a topic only after a drain**: wait until every consumer of the topic has no lag.
  Otherwise the later events of an aggregate can land on a new partition and be applied before its
  earlier ones, which are then discarded. That is a loss.
- **Kafka share groups (KIP-932) are not supported.** They hand records of one partition to several
  consumers at once, so order cannot hold.

## 4. Retry in place, never on a retry topic

When an event fails, retry that same record until it succeeds. Do not move it to a retry topic or a
dead letter topic and carry on with the next record: the later events of the aggregate would be applied
first, and the failed one then falls below the mark and is discarded.

The loop in [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#6-the-poll-loop) retries in place. If you use a
framework that has non-blocking retries or a dead letter publisher, turn them off for these listeners.
On Spring Kafka the default error handler of Tandem Inbox does this, and `@RetryableTopic` is refused at
startup: see [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka).

A record that can never succeed (a poison event) is a decision for a person, not a loop. See
[Errors and Poison Events](https://tandem-inbox.readthedocs.io/en/latest/errors/).

## 5. Checklist

| Check | Where |
|---|---|
| The producer writes with `lockedWrite()` or flushes on the aggregate root | Producer |
| The outbox id is an identity with cache 1 | Producer |
| The producer's restore and failover runbooks warn its consumers | Producer |
| Plain consumer group, no share group | Consumer |
| Nobody adds partitions while a consumer has lag | Operations |
| A failed record is retried in place; no retry topic, no dead letter skip | Consumer |
