<!-- Generated from guide/errors.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Errors and Poison Events

What happens when a handler fails, when a record cannot be read, when the database fails, when events
arrive out of order, and when a record is passed over without a decision. And what to watch.

!!! question "The question this page answers"
    **What does each failure do to my data, and what must my consumer do about it?**

The rule underneath all of it: the library never classifies a failure as retriable or permanent. Every
failure is a failed attempt, and the loop retries the same record in place. Passing a record over is a
decision made by a person.

## 1. Handler failures

When the handler throws, `apply`:

1. marks the transaction rollback only, so the mark and the handler's writes are both undone;
2. counts the failure and logs it at `WARN`, with the attempt number when the record has a position;
3. rethrows. An unchecked exception or an `Error` unchanged; a checked exception wrapped in
   `InboxHandlerException` with the original as its cause.

`JdbcTransactions.run` rolls back and rethrows it. Your loop then seeks the partition back to the record
and commits the offsets of the records before it, as in
[Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#6-the-poll-loop). The next poll hands the same record again, and
the mark, undone, lets the handler run again.

The loop pauses before the retry so a failing record does not spin: `consumer.pause` for its partition,
and `consumer.resume` after a delay. Do not sleep: the thread serves all of its partitions, so a sleep holds
back the healthy ones too, and one longer than `max.poll.interval.ms` costs the consumer its place in the
group. A record that always fails keeps its partition stopped: that
is the intended behaviour, because moving past it would lose its effect and break the order of its
aggregate.

A failure that happens after the handler returned (a deferred constraint at commit, a connection lost)
is a failed attempt too. It is counted once and the record is retried the same way.

On Spring the container and its error handler play the part of the loop: the transaction rolls back and
the record is retried in place, as [section 9](#9-spring-kafka) describes.

## 2. An unreadable record

When the envelope reader cannot read a record (a missing `ce_id`, `ce_source` or `ce_subject`, an id
that is not a number) it throws `EnvelopeException`. The message names the attribute, never a header
value. It is a **poison event**: retrying it will never help.

- The record has no usable identity, so the mark cannot record a decision about it.
- If your loop treats it like any other failure, it is retried in place and its partition stays stopped.
  That is safe, and visible: the same `WARN` repeats and consumer lag grows.
- Do not silently drop it. Alert on it, look at the record, and once you know it is not an event of
  Tandem, move the group's offset past it with Kafka's own tools.
- Records that should never be read by this consumer (another producer's format on the same topic) are
  better kept off the topic, or filtered by header before the reader.

The reader is also where a different envelope plugs in. `TandemRawReader` reads Tandem's raw envelope:

```java
EnvelopeReader reader = new TandemRawReader("orders-service");   // the source, from your configuration
```

It takes the id from the `tandem-id` header and the aggregate from the record key, so the key must be
text. Your own reader implements `EnvelopeReader` and is checked with the
[contract kit](https://tandem-inbox.readthedocs.io/en/latest/testing/#3-the-contract-kits).

## 3. Store failures

A database failure while advancing the mark (connection lost, timeout) surfaces as `MarkStoreException`.
The original `SQLException` is its cause, so you can read its SQL state. Like a handler failure, it
marks the transaction rollback only, is counted and logged, and is retried in place.

Retry it. These cases deserve a name:

- **Serialization failure** (SQL state `40001`). It can happen when your `DataSource` uses an isolation
  level above READ COMMITTED and two consumers race on one mark. Nothing is wrong with the data: retry.
- **Deadlock or lock wait timeout on MySQL.** Retried like the others: see [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#5-failures-of-mysql).
- **Missing or old schema.** `IllegalStateException` on the first use of the store, naming the schema
  version found and the one needed. It is not retried: apply the schema (see
  [Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#3-create-the-schema)).

## 4. Ordering violations

An event whose id is not above the mark, with no sign that it is a redelivery, is an **ordering
violation**: probably the producer does not serialize its writers, or its ids went back (see
[Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/)). The library tells it from an ordinary duplicate like this:

| What it sees | Classified as |
|---|---|
| Same partition, offset at or below the stored one | Redelivery (offsets moved back, rebalance). Never reported. |
| The id is among the last ids kept for the aggregate, or among its skipped ids | Republish (the producer sent it twice) or a skipped event read again. Never reported. |
| Anything else | Ordering violation. |

An ordering violation is logged at `ERROR` and counted, under either policy. What happens to the event
depends on the policy of the builder:

| Policy | Effect | Use |
|---|---|---|
| `DISCARD` (default) | `apply` returns `ORDER_VIOLATION`. The event is acknowledged and **not applied**. | You prefer the consumer to keep going and an alert to tell you. |
| `FAIL` | The transaction is marked rollback only and `apply` throws `OrderViolationException`, which carries the event and the mark found. The record is retried, and its partition stops. | You prefer to stop than to lose an event. |

```java
MarkInbox.builder("billing", store, transactions)
        .orderViolationPolicy(OrderViolationPolicy.FAIL)
        .build();
```

Under `FAIL` the partition stays stopped until someone resets the mark or skips the event, with
`InboxAdmin`: see [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#4-runbook-an-event-held-by-the-fail-policy).

An ordering violation is a **critical** signal. The lost event is not recoverable by the consumer alone:
it needs a replay from the producer's outbox.

Limits of the diagnosis: a replay an operator runs from the outbox of an event older than the window
looks like a violation and is reported. The window (the number of ids kept per aggregate) is
`window(int)` on the builder, 8 by default.

## 5. What a duplicate costs

A duplicate or an ordering violation writes no data, but the conditional write takes the row's lock until
the transaction ends. Commit the transaction as usual and move on; do not hold it open.

## 6. Unrecorded skips

If a record's last attempt failed and your loop (or a framework) then passes over it, its effect is lost
and the mark never advanced. The library notices when the next record of that partition arrives:

- It remembers, for each partition, the record whose last attempt failed.
- When a **different record at a higher offset** shows up on that partition, it reads the mark of the
  failed record. If the mark is still below its id, and the id is not among the skipped ones, nobody applied it: an
  unrecorded skip.
- It counts it and logs it at `WARN`, with the structural ids of the skipped record.

Nothing is reported when the mark is at or above the id (another instance applied the record), when the id
is among the skipped ids (the recorded skip), when the offset went back (a rewind), or when the failed
record is simply being retried.

Limits, so you do not rely on it more than it can give:

- It is a **detection**, not a prevention: the effect is already lost when it fires.
- The memory is **in the process**, **per partition**, and holds one record. After a restart it is
  empty, and a skip that happened before the restart is never reported.
- When a transaction carrying several records is skipped whole, only the earliest is reported.
- A record with no position (not read from a partition of a Kafka topic) is not remembered.

The usual cause is a framework default that skips on failure after a few attempts. Check the error
handling of any framework you put around the consumer. Spring Kafka's own default is exactly that, and
[section 9](#9-spring-kafka) shows how the detection reports it.

## 7. Logs

`tandem-inbox-core` and `tandem-inbox-jdbc` log through `System.Logger`, with no logging dependency and
no configuration shipped. Route it to your logging system: the JDK default goes to
`java.util.logging`; with SLF4J use the `org.slf4j:slf4j-jdk-platform-logging` bridge.

| Logger | Level | Event |
|---|---|---|
| `com.codingful.tandem.inbox.core` | `DEBUG` | A duplicate (redelivery or republish). |
| `com.codingful.tandem.inbox.core` | `WARN` | A handler or store failure, with the attempt number, the exception's class and its message (on one line, at most 300 characters): keep secrets and payloads out of your exceptions' messages. |
| `com.codingful.tandem.inbox.core` | `ERROR` | An ordering violation, under either policy. |
| `com.codingful.tandem.inbox.core` | `WARN` | An unrecorded skip. |
| `com.codingful.tandem.inbox.jdbc` | `WARN` | A completion callback that threw. |
| `com.codingful.tandem.inbox.spring` | `DEBUG` | On MySQL, a `@TransactionalInbox` method that joined a transaction already open at `REPEATABLE READ`, once per method ([MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#3-call-the-inbox-before-you-read)). **Since 0.2.** |

Messages carry structural ids only: the consumer name, `ce_source`, `ce_id`, `ce_subject`, the stream,
partition and offset, the mark found and the exception class. Never the payload. The wording is not a
contract: alert on the level, not on the text. The operations on the marks (skip, reset, delete) log at
`INFO` on the core's logger, with their operator and reason. To put the ids of the event in your own log
lines, see [Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/#4-the-ids-in-your-logs).

## 8. Metrics

The core reports through the `InboxMetrics` port (package `com.codingful.tandem.inbox.core.port`). The
default is a no-op that costs nothing. Pass your own with `.metrics(...)`:

| Method | Called when |
|---|---|
| `applied` | A new event committed. |
| `duplicate` | A duplicate was discarded. |
| `orderViolation` | An ordering violation was found. Alert on any. |
| `handlerFailed` | An attempt failed; carries the exception class, or `none` if the transaction ended without committing and no exception passed through the inbox. |
| `unrecordedSkip` | A record was passed over without a decision. Alert on any. |
| `skipped` | An operator, or the `InboxSkipRecoverer`, skipped an event. |
| `stuck`, `unstuck` | A partition stopped on a failed or held record, and moved on again or went to another instance. After a rebalance `stuck` can be called again for the same event, with the time of its first failure: take the age from that argument. |
| `handleLatency` | The time from the start of `apply` to the commit. |
| `endToEndLatency` | From the event's `ce_time` to the commit, when the event has one. |

`applied` and the latencies are recorded when the transaction commits, not when the handler returns.
`isEnabled()` lets the core skip the timing work when nothing listens.

On Spring, a bean of type `InboxMetrics` is the one used. The Micrometer adapter, the metric names and
the alerts on them are in [Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/). In tests, use `RecordingMetrics`
(see [Testing](https://tandem-inbox.readthedocs.io/en/latest/testing/#2-metrics-in-tests)). Consumer lag is Kafka's own metric; this library does not
repeat it.

## 9. Spring Kafka

What changes when Spring's listener container owns the loop ([Getting Started with
Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/)). Everything above still holds; the container and its error handler
do what your loop does there.

**The default error handler retries without limit.** Unless the application defines a
`CommonErrorHandler`, Tandem Inbox provides one that retries the failed record in place, forever, with
exponential back off (`tandem.inbox.retry.initial-interval`, `multiplier`, `max-interval`; 1 second,
doubled, up to 1 minute). Every exception is retried, an unreadable record included, so a record that
always fails keeps its partition stopped and its lag grows: the behaviour of
[section 1](#1-handler-failures) and [section 2](#2-an-unreadable-record), and still a person's
decision to end.

**Only the partition of the failed record waits.** During the back off the other partitions keep moving,
also when one thread serves them all, and the consumer keeps its place in the group however long the pause
is. A retry comes at least one second after the last failure on the same thread, even with a shorter
`initial-interval`, so that the other partitions are read in between. A handler of your own waits as you built it: Spring Kafka's `DefaultErrorHandler` puts the thread to
sleep, so an event that keeps failing stops every partition of that thread.

**Spring Kafka's own handler skips.** Its `DefaultErrorHandler`, which Spring Kafka uses when you give it
nothing else, makes 10 delivery attempts in all, with no pause, and then skips the record with a log line. If you define one (or a
`DeadLetterPublishingRecoverer` that gives up on a record) and it skips, the record's effect is lost. The
inbox detects it as described in [section 6](#6-unrecorded-skips): when the next record of that
partition arrives and the skipped one was neither applied nor recorded as skipped, `unrecordedSkip` is called and a `WARN`
is logged. Alert on it. To stop after a number of attempts, the skip must be a recorded decision: set
`tandem.inbox.retry.skip-after-attempts`, with an `InboxSkipRecoverer` bean for a dead letter topic, or give your own
handler an `InboxSkipRecoverer`, as [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#31-after-a-number-of-attempts-on-spring) shows.

**Checked exceptions roll back.** In the annotation tier the method's own exception is rethrown
unchanged, checked ones included, after the transaction is marked rollback only. In the plain tier a
checked exception comes out of `apply` wrapped in `InboxHandlerException`, unchecked, so `@Transactional`
rolls back for it. No `rollbackFor` is needed in either.

**Do not swallow the inbox's exception.** A listener that catches what `apply` threw and returns normally
gets, at the commit, a `TransactionRolledBackException`: the transaction was already rollback only. The
record is retried; it is never acknowledged with its effect undone.

**Dead letter records.** A record that Spring's `DeadLetterPublishingRecoverer` (or a retry topic)
published carries the `kafka_dlt-original-topic` header. `SpringKafkaDelivery` reads it under the stream
of that **origin topic** and without a position, so a record re-driven from a dead letter topic is
compared with the marks of the topic it came from. If the aggregate has moved on, it falls below the mark
and is discarded or reported, never applied out of order. Listen to a dead letter topic with the same
listener methods, and the same consumer name.

**Retry topics are refused.** `@RetryableTopic` on a `@TransactionalInbox` listener fails the startup:
a retried record arrives after the later events of its aggregate were applied on the main topic, so it
could only come back below the mark. Retry blocking, in place, which is what the default handler does.
Retry topics configured by a `RetryTopicConfiguration` bean are not detected at startup; their records
are reported as ordering violations.
