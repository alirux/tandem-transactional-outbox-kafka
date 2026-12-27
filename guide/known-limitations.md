# Known Limitations

---

## 0. Who this page is for

You are deciding whether Tandem fits, or something it did surprised you. Each point below is a deliberate
trade-off or a known gap in what ships today, not a bug report.

!!! question "The question this page answers"
    **What does Tandem not do, or do differently from what I might expect, and what can I do about it?**

This page is about the outbox. The limits of the consumer side are in the
[guide of Tandem Inbox](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/).

---

## 1. Delivery and order

### 1.1 A permanently failed event stops its aggregate

A row that uses up its attempts (`max-attempts`, 10 by default) blocks every later event of that aggregate.
Other aggregates are not affected. The `blocked.count` metric shows how many events are waiting behind a
failure. Replay or discard the failed row to unblock them: see
[Recovering messages](admin-api.md#33-recovering-messages).

**Since 1.1** you can list the aggregate types that may go on without an event that can never be delivered. Those
consumers then miss the event, and a guard stops the discards when there are too many at once: see
[Discarding an event instead of blocking](reliability.md#27-discarding-an-event-instead-of-blocking).

### 1.2 Tandem preserves order, it does not create it

Concurrent writers to one aggregate must be serialized by your write side: with a row lock, with an explicit
flush before the outbox insert, or with `lockedWrite()`. See
[the precondition](adoption.md#1-the-one-precondition-that-can-actually-block-you).

The relay reports the violations it sees, in `tandem.outbox.order_violation.count`, but that check is a help
and not a proof. **A reading above zero is always real; zero never proves that the order is right.** The check
is held in memory by each worker, so it is lost on a restart and when `LEASE` moves a bucket to another
instance, and it covers at most 4096 aggregates per worker. Its reach also depends on the mode: with `seq(...)`
it also catches a numbering that disagrees with the insert order, while an `unsequenced()` row is judged on its
`id`. The details are in
[HLD-seq §6](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/HLD-seq.md#6-detection-what-it-sees-and-what-it-reads-to-see-it).

### 1.3 The relay finds a row by polling

The wait adapts to the traffic. It restarts at `poll-interval-floor` (10 ms) after every claim that found work,
and climbs to `poll-interval` (100 ms) while a bucket stays quiet. A row written into a live stream waits
milliseconds; the first row after a quiet stretch can wait the full interval. Both ends are settings.

On PostgreSQL the opt-in `tandem.outbox.wakeup: pg-notify` removes that last wait. It can only make discovery
faster: a signal that is lost costs latency and nothing else. See
[Performance and Sizing](performance-and-sizing.md#21-latency-how-long-until-kafka-has-the-event).

---

## 2. Configuration and platform

### 2.1 The bucket count never changes

Choose `bucket-count` once, before the first deployment (256 by default). An existing outbox cannot be
re-sharded: see [Changing it](reliability.md#44-changing-it).

### 2.2 Configuration is read once, at startup

The relay, or a single bucket under `LEASE`, can be paused and resumed while it runs. Settings such as
`poll-interval` need a restart to change.

### 2.3 Blocking JDBC only

The relay is a pool of threads over a `DataSource`. R2DBC and reactive pipelines are not supported.

This does not limit the threads of your application: on virtual threads it works with no configuration, because
Tandem's write path holds no monitor and cannot pin a carrier, and the relay keeps its own platform threads. The
measurements are in
[virtual-threads-decision.md](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/virtual-threads-decision.md).

### 2.4 PostgreSQL only

It is the only supported database. MySQL is designed, not built:
[Database Compatibility](compatibility.md#6-not-supported-and-why) says which engines are covered and why the
others are not.

---

## 3. What has not been measured

- **Throughput on dedicated cores.** Every measurement comes from a burstable host, whose capacity changes with
  recent CPU use: its ceiling has ranged from 575 to 1450 events/s, while latency stayed stable. What a host
  with cores of its own sustains is not known yet. See
  [Performance and Sizing](performance-and-sizing.md#1-what-to-expect).
- **Recovery from saturation on small hardware.** The load test that drives the relay past its ceiling expects
  the backlog to drain inside a fixed time. Two cores need longer than that, so the scenario fails there.
  Nothing is lost or reordered while it happens: only the deadline is missed.
