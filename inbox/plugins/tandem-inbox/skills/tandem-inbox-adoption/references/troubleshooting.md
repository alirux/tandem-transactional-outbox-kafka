<!-- Generated from guide/troubleshooting.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Troubleshooting

Something does not work and you want the shortest path from what you see to what to do. The sections are
organized by symptom. Each one gives the signal, the cause and the page that fixes it.

!!! question "The question this page answers"
    **The consumer does not start, an event is applied twice, an event is missing, or a partition has
    stopped: what is the cause, and where is the fix?**

This page does not repeat the other chapters; it points into them. The log levels it mentions are those
of [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#7-logs), the metrics are those of [Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/#1-the-metrics),
and the tools to repair marks are those of [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#2-the-operations).

## 1. The first two minutes

Three readings separate most problems from each other.

1. **The log.** Filter the logger `com.codingful.tandem.inbox` and its sub-loggers. `ERROR` is an
   ordering violation. `WARN` is a failed attempt or an unrecorded skip. Nothing at all while events
   arrive usually means the inbox is not in the path.
2. **The counters,** if you have the Micrometer adapter: `tandem.inbox.applied`,
   `tandem.inbox.duplicates`, `tandem.inbox.order_violation.count`,
   `tandem.inbox.handler.failures`, `tandem.inbox.unrecorded_skip.count`.
3. **The partition's lag and `tandem.inbox.stuck.age_seconds`.** Lag growing with a stuck age above zero
   is a stopped partition; lag growing with a stuck age of zero is a slow consumer.

| What you see | Go to |
|---|---|
| The application or the consumer fails at startup | [Section 2](#2-the-consumer-does-not-start) |
| The first event fails with an exception about a transaction | [Section 2.3](#23-no-transaction-or-the-wrong-one) |
| The handler runs again for an event it already handled | [Section 3](#3-the-handler-runs-twice-for-the-same-event) |
| `order_violation.count` above zero, or `ERROR` lines | [Section 4](#4-events-are-discarded-as-ordering-violations) |
| A partition stops, lag grows, the same `WARN` repeats | [Section 5](#5-a-partition-is-stuck) |
| An effect is missing and nothing was reported | [Section 6](#6-an-event-was-lost-without-a-signal) |
| `unrecorded_skip.count` above zero | [Section 6](#6-an-event-was-lost-without-a-signal) |
| No metrics, no spans, no ids in the logs | [Section 7](#7-no-metrics-no-spans-no-ids-in-the-logs) |

## 2. The consumer does not start

### 2.1 The schema

On Spring the context checks the schema once every bean exists. In plain Java the check happens on the
first use of the store. Either way the failure is an `IllegalStateException`:

| Message starts with | Cause | Fix |
|---|---|---|
| `the Tandem Inbox schema is missing (tandem_inbox_meta unreadable)` | The tables were never created, the connection points at another database or schema, or its user has no `SELECT` on the table. | Apply the changelog with your migration tool ([Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#3-create-the-schema)). Check the `search_path` of the connection (on MySQL, the database in its URL) and the grants of its user. |
| `Tandem Inbox does not run on` | The database is MariaDB, or a MySQL older than 8.4. | [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#1-which-mysql). |
| `the Tandem Inbox schema would confuse one mark with another` | On MySQL, a column of the tables has another collation: they were created by hand, or converted. | Create them from the [shipped schema](https://tandem-inbox.readthedocs.io/en/latest/mysql/#2-install). |
| `the Tandem Inbox schema is at version N, this release needs M` | The library was upgraded before its new changeset was applied. | Apply the new files of the changelog, in order. Never edit one you already applied. |

The original `SQLException` is the cause of the first one: read it to tell a missing table from a missing
permission. A database that cannot be reached is a `MarkStoreException` instead. On Spring it does not fail
the context at startup: it is logged at `WARN` ("the Tandem Inbox schema could not be checked at startup")
and checked again on the first record.

### 2.2 What Spring refuses

The context fails with a message that names the bean and the method, so the fix is in the message. The
full table is in [Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/#7-what-is-refused-at-startup).
The ones people meet first:

| Message contains | Cause |
|---|---|
| `must not be private, static or final` | A `@TransactionalInbox` method the proxy cannot intercept. |
| `the bean is not proxied with the @TransactionalInbox advisor` | A `final` class, or a bean Spring does not proxy. |
| `the transaction advisor is not before the @TransactionalInbox advisor` | Transaction management is not enabled, or there is no transaction manager. |
| `takes exactly one ConsumerRecord parameter` | The listener has none, or two. |
| `@RetryableTopic is not supported` | Non-blocking retries cannot keep the order of an aggregate ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)). |
| `a batch listener is not supported` | `batch = "true"`, or a batch container factory. |
| `a share group container factory is not supported` | Share groups cannot keep order ([Prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/#3-one-consumer-at-a-time-per-aggregate)). |
| `tandem.inbox.retry.skip-after-attempts must be at least 1` | The property is zero or negative. |
| `tandem.inbox.retry.skip-after-attempts needs a single PlatformTransactionManager` | The recorded skip needs one transaction manager to run in. |
| `the InboxSkipRecoverer bean needs tandem.inbox.retry.skip-after-attempts` | Without a limit of attempts the recoverer would never run ([Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#31-after-a-number-of-attempts-on-spring)). |

Two things have no message because nothing fails. Without `tandem.inbox.consumer` there is no `Inbox`
bean in the plain tier, so an injection point for it fails with Spring's own "no qualifying bean". And a
listener without the annotation is simply not covered: check that the annotation is on the method Spring
calls, not only on an interface.

### 2.3 No transaction, or the wrong one

`apply` and every operation of `InboxAdmin` run in the caller's transaction and fail before touching any
mark when there is none. That is a programming error, not a failed attempt, and it repeats on every
record.

| Exception message starts with | Where | Fix |
|---|---|---|
| `no transaction is active on this thread: call apply inside run or call` | Plain Java | Call `apply` inside `JdbcTransactions.run` or `call` ([Getting Started](https://tandem-inbox.readthedocs.io/en/latest/getting-started/#4-wire-the-pieces)). |
| `no Spring transaction is active on this thread` | Spring, plain tier | Call the inbox inside a `@Transactional` method or a `TransactionTemplate`. |
| `the active Spring transaction is not bound to this DataSource` | Spring, several `DataSource` beans | Name the transaction manager of the database that holds your effects ([Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/#9-several-datasources-and-jpa)). |
| `a transaction is already active on this thread` | Plain Java | `JdbcTransactions.run` does not nest: do not call it from inside another one. |

## 3. The handler runs twice for the same event

First read the mark of the aggregate with `InboxAdmin.mark`, or in SQL:

```sql
SELECT consumer, source, stream, aggregate_id, mark, recent_ids, skipped_ids, last_partition, last_offset, updated_at
  FROM tandem_inbox_mark
 WHERE aggregate_id = 'order-17';
```

The key of a mark is `(consumer, source, stream, aggregate_id)`. The event is a duplicate only against
the mark with the same four values.

| What you find | Cause | Fix |
|---|---|---|
| No row for the event's source and stream, or a row under another consumer name | The consumer name, the stream or the producer's `ce_source` changed. A new key has no marks and applies everything. | Name them once and keep them ([Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/#6-consumer-name-and-stream)). To go back to the old marks, restore the old name. If the change was meant, it is a rebuild: [Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#8-runbook-a-rebuild-under-a-new-name). |
| The row exists and `mark` is at or above the event's id | The handler did not run twice for this record: the effect you see twice comes from somewhere else. Look at the next two rows. | Check the metrics: `tandem.inbox.duplicates` should have counted it. |
| The row exists, the mark is below the id, and the effect is already in your data | The handler wrote through another connection, or to another database, than the mark's transaction. The mark was rolled back, the effect was not. | The first rule of the [handler contract](https://tandem-inbox.readthedocs.io/en/latest/handler-contract/#1-the-three-rules): the same database, the connection of the transaction. |
| The effect is outside your database (an email, an HTTP call) | A retry after a rollback repeats it. The transaction cannot undo it. | The second rule of the handler contract: your own outbox, or an idempotency key from `ce_source` and `ce_id`. |
| A recent row in `tandem_inbox_operation` | An operator reset or deleted the marks, so the events apply again (a reset also undoes the skips from its id on). | [The record of the operations](https://tandem-inbox.readthedocs.io/en/latest/recovery/#9-the-record-of-the-operations). |
| Several instances, each with its own database (a local file, an in memory database) | Each instance keeps its own marks. | One database for all instances of a consumer name. |

A restore of your own database from a backup is not a cause: effects and marks go back together
([Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#1-what-needs-no-tool)).

## 4. Events are discarded as ordering violations

**Recognize it.** `tandem.inbox.order_violation.count` rises, and an `ERROR` line names the consumer,
`ce_source`, `ce_id`, `ce_subject`, the stream, the partition and offset, and the mark found. Under the
`DISCARD` policy the event was acknowledged and not applied; under `FAIL` the partition has stopped.

The cause is on the producer or in the topic, never in your handler. Read the pattern:

| Pattern | Cause | Fix |
|---|---|---|
| A few isolated aggregates, now and then | The producer does not serialize its writers: a later event committed with a lower id. | [Prerequisites, section 1](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/#1-serialized-writers-on-the-producer). Ask the producer team for `lockedWrite()` or an explicit flush. |
| Many aggregates of one `ce_source` at once, after a restore, a failover or a recreated outbox table | The producer's ids went back. | [Runbook](https://tandem-inbox.readthedocs.io/en/latest/recovery/#7-runbook-the-producers-ids-went-back). |
| Right after partitions were added to a topic | Later events of an aggregate landed on a new partition and were applied first. | [Prerequisites, section 3](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/#3-one-consumer-at-a-time-per-aggregate). Add partitions only after a drain. |
| After events were moved to a retry or dead letter topic and came back | A retried record returns after the later events of its aggregate. | [Prerequisites, section 4](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/#4-retry-in-place-never-on-a-retry-topic). |
| An operator replayed an old event from the outbox | Older than the window of ids kept per mark: indistinguishable from a violation. | Expected. Raise `tandem.inbox.window` if replays are routine ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#4-ordering-violations)). |

The event is lost for the consumer: the fix on the consumer is a replay from the producer's outbox after
the cause is removed. The `tandem.inbox.window` default is 8; a larger window recognizes more republishes
as such and costs an array of ids per mark.

## 5. A partition is stuck

**Recognize it.** Lag grows on one partition, `tandem.inbox.stuck.age_seconds` is above zero for it, and
the same `WARN` repeats with a growing attempt number. `tandem.inbox.handler.failures` rises with the
class of the exception as a tag.

A stopped partition is the intended behaviour for a failing record: moving past it would lose its effect
and break the order of its aggregate. Find out which kind of failure it is.

| The log or the tag says | Cause | What to do |
|---|---|---|
| An `EnvelopeException` ("missing header ce_id", "missing header ce_source", "missing header ce_subject", a header that is not a number) | The record is not an event Tandem published, or another envelope is on the topic. | [Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#2-an-unreadable-record): look at the record, then move the group's offset past it. |
| A `MarkStoreException` | The database failed: connection lost, timeout, serialization failure. | Fix the database. The record is retried by itself ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#3-store-failures)). |
| An `IllegalArgumentException` that starts with `source` or `stream` | On MySQL, a `ce_source` or a stream name with a character it cannot store, or a space at the end. | [On MySQL](https://tandem-inbox.readthedocs.io/en/latest/mysql/#4-the-names-of-the-producer-and-of-the-stream). |
| Your own exception, from the handler | A handler bug or a rejected payload. | [Runbook: a poison event](https://tandem-inbox.readthedocs.io/en/latest/recovery/#3-runbook-a-poison-event), or fix the bug and let the retry succeed. |
| An `OrderViolationException` | The `FAIL` policy held an event. | [Runbook](https://tandem-inbox.readthedocs.io/en/latest/recovery/#4-runbook-an-event-held-by-the-fail-policy). |
| `TransactionRolledBackException` | A listener caught the inbox's exception and returned normally. | Let it propagate ([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)). |

If the failure is transient the partition moves by itself, and `stuck.age_seconds` returns to zero.
On Spring the retry pause grows up to `tandem.inbox.retry.max-interval` (1 minute by default), and only that
partition waits. If the other partitions of the consumer stand still too, the application has an error
handler of its own that sleeps between the attempts
([Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#9-spring-kafka)).

To end the loop on a record that can never succeed, use the recorded skip, never a framework's own skip:
[Recovery](https://tandem-inbox.readthedocs.io/en/latest/recovery/#3-runbook-a-poison-event).

## 6. An event was lost without a signal

**Recognize it.** An effect is missing from your data, `order_violation.count` did not rise, and the
event is on the topic.

| Cause | How to tell | Fix |
|---|---|---|
| A framework skipped a failed record | `tandem.inbox.unrecorded_skip.count` rose, or a `WARN` names the skipped record, when the next record of its partition arrived. | Fix the error handler: [Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/#8-the-default-error-handler). Replay the lost event from the producer's outbox. |
| A republish classified as such | The reused id was among the last ids kept for the aggregate; it counts in `tandem.inbox.duplicates`, not as a violation. It follows a producer whose ids went back. | [Runbook](https://tandem-inbox.readthedocs.io/en/latest/recovery/#7-runbook-the-producers-ids-went-back), step 4. |
| The process restarted after the skip | The detection memory is per partition and in the process: a skip before the restart is never reported ([limits](https://tandem-inbox.readthedocs.io/en/latest/errors/#6-unrecorded-skips)). | Compare the producer's outbox with the marks of the aggregate. |
| The event was never produced for this consumer | The consumer reads another topic or stream than you think. | Check the `stream` of the marks against the topic. |
| An operator skipped it | A row in `tandem_inbox_operation` of kind `SKIP`. | [The record of the operations](https://tandem-inbox.readthedocs.io/en/latest/recovery/#9-the-record-of-the-operations). |

The detection of an unrecorded skip fires when the next record of the partition arrives, so a partition
that goes quiet right after the skip reports it late.

## 7. No metrics, no spans, no ids in the logs

Each of the three is an adapter, and nothing is on until you add it ([Observability](https://tandem-inbox.readthedocs.io/en/latest/observability/)).

| Symptom | Cause | Fix |
|---|---|---|
| No `tandem.inbox.*` meters in plain Java | The inbox was built without `.metrics(...)`, so it uses the no-op default. | [Observability, section 1.1](https://tandem-inbox.readthedocs.io/en/latest/observability/#11-plain-java). |
| No `tandem.inbox.*` meters on Spring | `tandem-inbox-micrometer` is not on the classpath, there is no `MeterRegistry` bean, or an `InboxMetrics` bean of your own took precedence. | [Observability, section 1.2](https://tandem-inbox.readthedocs.io/en/latest/observability/#12-spring-boot). |
| The counters exist but never move | The meter names carry the Micrometer conversion of your registry (dots become underscores, counters gain `_total` on Prometheus). | Query the converted names ([alerts](https://tandem-inbox.readthedocs.io/en/latest/observability/#2-alerts)). |
| No span for an event | The event carries no trace context: the producer did not propagate one, so there is no span rather than a lone one. | Turn on trace propagation on the producer ([Observability, section 3.1](https://tandem-inbox.readthedocs.io/en/latest/observability/#31-plain-java-with-opentelemetry)). |
| No span on Spring | Spring Kafka's listener observation is off, or no tracing bridge is present. | [Observability, section 3.2](https://tandem-inbox.readthedocs.io/en/latest/observability/#32-spring-boot). |
| No `ce_id` in your own log lines | In plain Java the MDC recorder is not added; on Spring `tandem.inbox.logging.mdc` is `false`, or your pattern does not print the keys. | [Observability, section 4](https://tandem-inbox.readthedocs.io/en/latest/observability/#4-the-ids-in-your-logs). |
| None of the library's own log lines | `System.Logger` goes to `java.util.logging` by default and is not routed to your logging system. | [Errors, section 7](https://tandem-inbox.readthedocs.io/en/latest/errors/#7-logs). |

## 8. When it is still unclear

Collect, before asking anyone, the following. None of it contains a payload.

- The version of every `tandem-inbox-*` module (the BOM version) and of Spring Boot and `kafka-clients`.
- The `WARN` and `ERROR` lines of `com.codingful.tandem.inbox` around the failure, with their ids.
- The row of `tandem_inbox_mark` for the aggregate, and the latest rows of `tandem_inbox_operation`.
- The `ce_source`, `ce_id` and `ce_subject` headers of the record, and its partition and offset.
- The [compatibility](https://tandem-inbox.readthedocs.io/en/latest/compatibility/) of your platform versions.
