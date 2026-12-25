# Tandem Inbox: RabbitMQ

Status: draft. Direction only, not designed yet: increment 8 of the roadmap
([HLD §6.1](HLD.md#61-roadmap-after-the-first-release)). Part of the [HLD](HLD.md); the reasoning is in
[background.md](background.md#7-rabbitmq).

Tandem also publishes to RabbitMQ (`tandem-rabbitmq`). Tandem Inbox follows, after Kafka.

## 1. Module

`tandem-inbox-rabbitmq`: the consumer on `amqp-client` (AMQP 0.9.1), the counterpart of
`tandem-inbox-kafka`. It reads the `cloudEvents_*` headers of the CloudEvents AMQP binding that Tandem
writes, and maps them to the attributes of [HLD §2](HLD.md#2-event-identity).

## 2. Prerequisite: one consumer at a time per aggregate

RabbitMQ has no partitions: several consumers on a queue process its messages concurrently. The mark
needs each aggregate's events applied in order, so the queue topology must give them to one consumer
at a time. The two arrangements Tandem documents for its own ordering:

- a queue with `x-single-active-consumer`;
- a consistent-hash exchange keyed on the aggregate id, with one consumer per bound queue.

Within the consumer, messages are processed one at a time. A topology without either arrangement is
reported by `order_violation.count` ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer)), not
prevented.

- No offset: the diagnosis relies on the window of last N ids alone, and every redelivery older than
  the window is reported.
- The stream in the key of the mark is a logical name ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)):
  the queue by default; with a consistent-hash exchange, a name configured once and shared by the
  queues bound to it, so that a rebinding does not move an aggregate to empty marks. A dead letter
  queue re-driven later is read under the stream of its origin queue.

## 3. Acknowledgement and errors

- **Manual acknowledgement**, sent after the database commit: it plays the role of the offset commit.
  A crash in between redelivers the message, and the mark discards it.
- **A failing handler is retried in place**, with backoff, the message unacknowledged. Never a
  `nack` with requeue: the messages already prefetched behind it would be applied first, and the
  failed one would then fall below the mark.
- **Never a `reject` to a dead letter exchange** without the skip of
  [HLD-recovery §2](HLD-recovery.md#2-operations): it is a skip, so it is recorded and its id is refused from then on.
- A requeue or a reject configured anyway is detected as an unrecorded skip, per queue
  ([HLD-observability §1.1](HLD-observability.md#11-unrecorded-skips)).
- When the in place retry outlasts the broker's `consumer_timeout`, the channel is closed and the
  message redelivered: the consumer reopens and resumes on it.

## 4. Spring AMQP

`tandem-inbox-spring-rabbit` follows [HLD-spring](HLD-spring.md) with `@RabbitListener`. Spring AMQP's
defaults conflict with §3 (requeue on failure, prefetch 250), so for the listeners carrying
`@TransactionalInbox`:

- retry in place through a stateless retry interceptor, without limit by default;
- a recoverer that performs the recorded skip, opt-in, as `InboxSkipRecoverer` on Kafka;
- startup fails if such a listener has more than one concurrent consumer.

## 5. Recovery differs

A classic or quorum queue keeps no history: a consumed message cannot be read again by moving an
offset. [HLD-recovery §1](HLD-recovery.md#1-what-needs-no-tool) changes accordingly:

- Redelivery of past events comes from Tandem's relay: a replay of the outbox rows, while they are
  retained.
- After a restore of the consumer's database, the lost events are replayed from the producer's
  outbox; the mark discards the overlap.
- Reprocessing is a reset of the mark plus a replay from the outbox.

## 6. Open questions

- RabbitMQ streams, which keep history and offsets: a later adapter, or out of scope.
- Whether the `redelivered` flag can stand in for the offset comparison: it is only a hint (a message
  may have been delivered without being applied), so it can soften the report, not replace the window.
- Whether the adapter can verify the queue topology at startup (for instance
  `x-single-active-consumer` through the management API), or only report violations.
