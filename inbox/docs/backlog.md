# Tandem Inbox: Backlog

Work found outside the increments of [HLD §6](HLD.md#6-increments), in order of priority. Snapshot of
2026-12-26.

The number of an item never changes: a new item takes the number after the highest one used, whatever its
section, so the sections are not in numeric order. An item is done like an increment: its design first
(the HLD or LLD it names), then its tests, Javadoc and guide.

| Priority | Meaning |
|---|---|
| P1 | Now. |
| P2 | Next, before new features. |
| P3 | When an adopter needs it, or the design it depends on exists. |
| P4 | Direction, to design when it becomes an increment. |

P2 is the user's: the poisoned mark and the guide page on personal data. P3 and P4 are proposals, to
confirm.

## P1: now

None.

## P2: next

### 1. Say when a mark was raised above the producer's ids

The log of an ordering violation carries how far the event's id is below the mark, and the partition and
offset of the record that raised it; the guide's recovery page gets the runbook of
[HLD-recovery §5](HLD-recovery.md#5-a-mark-raised-above-the-producers-ids). A test or hand written message on
a production topic then reads as what it is instead of as a reordering.
Design: [HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads),
[background §4.6](background.md#46-a-mark-raised-above-the-producers-ids).

### 2. Allowed sources per stream

A consumer declares which `ce_source` values each stream may carry; a record from another source is rejected
before `advance`. Closes the misrouted record and the second producer writing to a topic; not two producers
configured with the same `ce_source`. Core and configuration only (Spring properties, the plain tier's
builder).

### 3. A rejected record never moves the mark

A record rejected by item 2 (later by item 13) is passed over like an unreadable one: counted, logged, sent to
the dead letter delegate if any, never skipped, since a skip writes in the marks. Today `InboxSkipRecoverer`
passes over an `EnvelopeException` only: a rejection as such an exception needs no new `Outcome`. To check
on the Spring error handler, the plain tier and the CLI's views.

### 5. Guard an operator's skip

The skip of an id far above the mark (a mistyped 15,000 for 1,500) shows the distance and asks for
confirmation on a terminal; in the Admin API, a field of the response at least. A typo leaves the poison event
in place and refuses the event with the mistyped id, if the aggregate ever has one. Contract first
(`docs/admin-api.openapi.yaml`, additive), then the CLI.

### 6. Propose to Tandem an id the producer can sign

[tandem-proposals §10](tandem-proposals.md#10-an-id-the-producer-can-sign): draw the outbox id before the
insert, so a signature can cover it. To discuss before Tandem 1.0, because it is the prerequisite of item 13
and the only defense against a writer that is not the producer.

### 7. A guide page on personal data and GDPR

As Tandem's `guide/personal-data.md` does for the outbox: where the inbox puts personal data (the aggregate
id in the marks, the operations' operator and reason, logs, MDC, span attributes, the exception's message in
the failure log, the Admin API and the CLI), how long it stays (marks and operations: forever today), who can
read it, what to do on an erasure request (deleting a mark makes the next redelivery apply the event again;
the seal of item 10 does not exist yet), a checklist. Not legal advice. Describes what the inbox does today;
items 8 to 12 update it as they land. In the guide's navigation, and among the adoption skill's references if
it copies the page. Source: [HLD-trust §3](HLD-trust.md#3-personal-data-the-inbox-holds).

### 23. The stuck gauge after a rebalance

`tandem.inbox.stuck.age_seconds` goes back to 0 only when the same instance sees the partition move on. A
partition revoked while it is stuck keeps its age growing on the old instance, so an alert on the maximum stays
on although the new owner has moved past the record, until the old instance restarts or gets the partition
back. The failure memory drops the partitions an instance loses: a call for a consumer that owns its loop, and
Spring Kafka's rebalance listener on Spring. Before `1.0.0`.
Design: [LLD-core §5.4](LLD-core.md), [LLD-observability §2.3](LLD-observability.md).

### 24. The schema compatibility gate

As Tandem's `schemaCompatTest`: the adapter of the previous release, from Maven Central, runs on the schema of the
working tree. Possible once `0.1.0` is published, needed before `1.0.0`
([LLD-release §10](LLD-release.md#10-decisions-to-confirm), decision 3).

## P3: when needed

### 8. A keyed pseudonym of the aggregate id

`HMAC-SHA256(secret, id)` in the marks and the operations instead of the id in clear, opt-in; mode and key id
in `tandem_inbox_meta`, fail fast on a mismatch; the Admin API hashes the id it receives.
[HLD-trust §3](HLD-trust.md#3-personal-data-the-inbox-holds).

### 9. The aggregate id and the exception's message in observability

A setting `clear`, `hashed` (item 8's pseudonym) or `omitted` for the aggregate id in logs, MDC and span
attributes; the exception's message out of the failure log on request. Attribute keys unchanged.

### 10. Seal an aggregate on an erasure event

`inbox.seal(key)` in the handler's transaction: the mark at its maximum and the id replaced by its pseudonym,
so that no later or redelivered event of the aggregate recreates erased data.
[HLD-trust §4](HLD-trust.md#4-erasure).

### 11. Retention of the marks

The open question of [HLD-data-model §5](HLD-data-model.md#5-open-questions), with storage limitation as a
second reason beside the size.

### 12. Retention of the operations

A retention of `tandem_inbox_operation`, or the pseudonym of its operator and reason after a period; the
open question of [HLD-data-model §5](HLD-data-model.md#5-open-questions).

### 13. Verify a producer's signature

A port called before `advance`, an adapter for the cryptography, the key chosen by `ce_source`, the
expected level from configuration (a header can raise it, never lower it), the rejection of item 3.
Depends on item 6 and on a signature format shared with the producer side.
[HLD-trust §2](HLD-trust.md#2-what-the-inbox-trusts).

### 14. A recorded skip for an erased subject

A recoverer that recognizes the exception thrown when a subject's key was destroyed and records the skip
with the reason `subject-erased`, instead of a stuck partition. [HLD-trust §4](HLD-trust.md#4-erasure).

### 15. Tamper evidence of the operations

A hash chain on `tandem_inbox_operation`, or each operation published as an event through the consumer's
outbox; a second approver for the skip of events that matter for an audit trail, to evaluate.
[HLD-trust §5](HLD-trust.md#5-audit-of-the-operations).

### 16. Personal data in the durable mode

An input to the design of increment 10: payloads stored as received, mandatory retention, deletion by
subject ([HLD-modes §5](HLD-modes.md#5-open-questions)).

### 25. The pause per partition for an application's own error handler

`PartitionRetryErrorHandler` is package private, so an application that adds a dead letter topic builds a
`DefaultErrorHandler`, which puts the thread to sleep and holds every partition of it. A public factory that
takes the recoverer and the back off gives it the same pause as the default handler.
[LLD-spring §3.4](LLD-spring.md).

### 26. CPU of the Spring scenario

`I2` has no CPU rows, because a Spring context runs its own listener. Measure it with the next campaign on the
reference host ([LLD-benchmark §8](LLD-benchmark.md#8-decisions-to-confirm), decision 10).

## P4: direction

### 17. Deduplication by id for random keys

A message independent of all others (a command with a random ordering key) leaves one mark per message,
never removed. A mode per stream that keeps `(source, id)` with a time to live, instead of the mark.

### 18. Correlation and causation ids

`InboxEvent` exposes the correlation and causation extensions; logs and MDC carry them; the Spring
integration hands `(source, id)` of the consumed event to the consumer's own outbox as the causation.

### 19. The tenant

A tenant column in the mark (an additive changeset) for deleting every mark of a tenant that leaves, and a
`tenant` attribute in logs and metrics where the observability is split per tenant.

### 20. Rebuilding a copy from an archive of events

A guide chapter: a new consumer name, the order of the erasure events, the replay marker of
[tandem-proposals §6](tandem-proposals.md#6-a-replay-marker-and-a-lockedwrite-marker).

### 21. RabbitMQ Streams and super streams

Ordering per key with replay on RabbitMQ; [HLD-rabbitmq](HLD-rabbitmq.md) covers classic queues only.

### 22. The durable mode as the acceptance of commands

Accept a command (deduplicate and store it) in the listener's transaction, execute it later in order per key,
and report the outcome at the end: a use case for the design of increment 10
([HLD-modes §5](HLD-modes.md#5-open-questions)).
