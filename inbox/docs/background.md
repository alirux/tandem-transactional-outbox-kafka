# Tandem Inbox: Background

The reasoning and the research behind the decisions in [HLD.md](HLD.md) and its topic files. The HLD states what was
decided; this document explains why, with examples and prior art.

## 1. Why the consumer needs its own deduplication

Tandem delivers each event to Kafka at least once, in order per aggregate. A consumer has the same
double write the producer had: it applies the effect in its own database and commits the offset to
Kafka, two systems. Committing after the effect reprocesses an event after a crash; committing before
it loses the event. Kafka's transactions cover only Kafka to Kafka, and no broker sees the consumer's
database. Hence the principle behind HLD §1: the effect and the progress marker must be in the same
transaction.

## 2. The high-water mark and serialized writers

### 2.1 Why the mark needs serialized writers

`ce_id` is the outbox row id, assigned when the row is inserted, not when its transaction commits. Two
transactions on the same aggregate can therefore commit in the opposite order of their ids, and the
relay publishes `[2, 1]` (measured by Tandem's `CommitOrderReorderIT`). No deduplication restores the
order:

- a table of processed events applies both, in the wrong order;
- the high-water mark discards `1` as a duplicate and loses it, silently.

An identity column with a cache larger than 1 breaks the growth of `ce_id` the same way, even with
serialized writers.

### 2.2 How the diagnosis tells a redelivery from a lost event

The mark alone cannot tell a redelivery from an event it has never seen: both have `ce_id <= mark`.
The last N ids the consumer **applied** (or that an operator skipped, §4.2) make the difference. A
redelivery repeats an event that was applied, so its id is normally among them; an id below the mark
that is not among them was never applied.

Example, with a producer that does not serialize its writers: two transactions on `order-1` get the
ids 7 and 8, and the one holding 8 commits first. The relay publishes 8, then 7. The consumer applies
8 (mark 8, last applied `[..., 8]`). Then 7 arrives: it is below the mark, but 7 was never applied, so
it is not a redelivery. Without the diagnosis it would be dropped as a duplicate, silently. It is
not applied anyway, because applying it now would apply it out of order, but it is counted and
reported (and, under the `fail` policy of HLD §4.1, it stops the partition, §5.1).

The window alone is a heuristic, the consumer-side mirror of the relay's `order_violation`. A true
duplicate old enough to have left the window looks the same as a lost event: after an offset rewind,
the id 3, applied long ago and no longer among the last N, would be reported as a violation. An offset
rewind is exactly the recovery the design calls free (§4.1), so a critical signal must not fire on it.

The partition and offset of the last record applied, stored with the mark, remove that case. Kafka
assigns offsets in the order records are appended, and the events of one aggregate are on one
partition. A record at an offset the mark has already passed was read before: it cannot be an event
that the producer committed late, since that event would have been appended later, at a higher offset.
Only a record at a new offset needs the window.

Example: on `order-topic`, partition 3, the events of `order-1` with ids 3, 5 and 9 sit at offsets
100, 240 and 500. The mark of `order-1` is 9, with offset 500, and the last N ids no longer hold 3.

- An operator rewinds the group to offset 0. The record at offset 100 (id 3) is below the mark and
  at an offset not above 500: a certain redelivery, discarded and never reported.
- The relay republishes the row of id 9 after a failover; it lands at offset 900. Below the mark, new
  offset, 9 among the last N: an ordinary duplicate.
- A producer that does not serialize its writers commits id 8 after id 9; it lands at offset 501.
  Below the mark, new offset, 8 not among the last N: reported.
- An operator replays the row of id 3 from the outbox; it lands at offset 950. Below the mark, new
  offset, 3 not among the last N: reported. This is the false positive that remains, and the replay
  header proposed to Tandem would remove it, since the consumer could then recognize a replay.

If the topic is repartitioned, an aggregate moves to another partition and the stored offset belongs
to the old one: the comparison does not apply and the window decides, as before. Adding partitions
while a consumer lags is a different matter: it loses events (§2.5). A topic deleted and
recreated restarts its offsets, so a republish there looks like a redelivery: it is a duplicate
either way, and the only loss of signal is a real violation among the first records of the new topic.
On RabbitMQ there is no offset, and the `redelivered` flag only says that the broker delivered the
message before, not that it was applied: the window decides alone.

### 2.3 Why share groups cannot carry the mark

Kafka 4.2 made share groups (KIP-932, "queues for Kafka") production ready on the broker [24]. A share
group spreads the records of one partition across its consumers, and the KIP guarantees offset order
only within one delivered batch: a batch that is redelivered arrives after later records were already
processed [23]. Example: A:5 goes to consumer 1, A:6 to consumer 2, which commits first. The mark of A
is 6; A:5 arrives below it, outside the last N, and is discarded and reported. It is the same loss as
two consumers on a RabbitMQ queue without single active consumer (§7.1), except that here no
configuration avoids it.

Two defaults make it worse for an inbox:

- **A delivery limit.** A record delivered `group.share.delivery.count.limit` times (5 by default,
  between 2 and 10) moves to the archived state and is not delivered again [23]: a skip that nobody
  decided, like the delivery limit of RabbitMQ's quorum queues (§7.2).
- **Rejection on error.** Spring Kafka's share container, in its default explicit mode, acknowledges a
  record with `REJECT` when the listener throws [25], and a rejected record is archived at once.

One property does hold: when a record's acquisition lock expires (`group.share.record.lock.duration.ms`,
30 seconds by default [26]) while its consumer is still working, the record can go to a second
consumer. Both may process it, and the mark lets only one commit: the row lock or the primary key
decides, the other sees a duplicate.

Share groups could become usable through reordering instead of discarding. With `ce_id` it is
impossible: ids have gaps, so after A:5 a consumer seeing A:7 cannot know whether A:6 exists. With
`ce_seq`, which Tandem emits optionally and contiguously per aggregate, it is possible: store the
early events and apply event n only after n minus 1. Tandem's own tracing design mentions a future
"inbox reorderer". It would be a variant of the durable mode, with all its costs, and only for
producers that emit `ce_seq`: hence out of scope for now.

### 2.4 Why the mark key includes the stream

`ce_subject` is the aggregate id alone. Tandem routes each aggregate type to its own topic
(`Order` to `order-topic`), and `ce_source` is per application, optionally per aggregate type. So one
source can publish `Order` 42 on `order-topic` and `Invoice` 42 on `invoice-topic` with the same
`ce_subject`. A consumer name that reads both, as a Spring listener on two topics does by default since
its consumer name is the group id, would keep one mark for two aggregates: `Invoice` 42 at id 300
would advance the mark past `Order` 42's next event at id 250, which would then be discarded.

The options considered:

- **The aggregate type in the key.** The cleanest in principle, but the envelope does not carry it:
  `ce_type` is the event type (`com.acme.order.placed`), equal to the aggregate type only when the
  event stored none, and a custom envelope may carry neither.
- **A consumer name per topic.** It needs no schema change, but leaves the merge one configuration
  mistake away, and the default would have to change on every integration.
- **The stream in the key**: the topic on Kafka, the queue on RabbitMQ. Every transport knows it
  without reading the envelope, and it is the granularity Tandem routes by. This is the choice.

The type would still be the better key, and Tandem could carry it in an additive header (a CloudEvents
extension attribute); HLD-tandem §3 records it as a proposal, nothing more.

**Why the stream is a logical name, not the physical topic.** A key taken literally from the topic
breaks whenever the same aggregate's events arrive under another topic name:

- **Retry topics.** A:5 fails and a framework forwards it to a retry topic (Spring's `@RetryableTopic`,
  SmallRye's `delayed-retry-topic`), or to a dead letter topic re-driven later. A:6 is applied on the
  main topic. Then A:5 arrives on the retry topic, where there is no mark: it is applied, out of order,
  and nothing reports it.
- **MirrorMaker.** A consumer moved to a mirror cluster reads `source.order-topic` and finds no marks:
  every redelivered event is applied again. Offsets are not preserved across the mirror either, so the
  stored offset would compare one cluster's position with another's.
- **A renamed topic or queue** starts with no marks, and would apply again every redelivered event.

The stream is therefore a logical name: the topic or queue by default, configurable per listener or
consumer, so that a mirror or a rename keeps its marks. A record read from a retry or dead letter
topic is mapped to the stream of its origin topic, and carries no partition or offset, since its
position belongs to another topic: A:5 then falls below the mark of A, at no known offset, outside the
window, and is reported as an ordering violation. It is still lost, which is why non blocking retries
stay refused (Spring at startup, Quarkus at build time, §9.2), but it is never applied out of order.
After a move to a mirror, the stored offsets belong to the old cluster; until the first applied record
overwrites them, a violation at a low offset can pass for a redelivery, the same loss of signal as a
recreated topic (§2.2), never a loss of event.

The decision is taken now, not left open, because the key of the mark is a frozen contract from the
first release: changing its meaning later would need a migration of every mark.

On a RabbitMQ consistent-hash exchange the queues share the aggregate type and split its aggregates by
hash; a queue added later moves some aggregates to another queue. The stream there is a name shared by
the queues of the exchange, so that a moved aggregate keeps its mark.

### 2.5 Why partitions are added only after a drain

Kafka routes a key to a partition by hash, modulo the partition count. Adding partitions moves some
aggregates to a new partition, and the records already written stay where they were. With a consumer
that lags this breaks the order of an aggregate.

Example: `order-topic` has 3 partitions, and the consumer is behind on partition 1. A:5, A:6 and A:7
sit there unread. The topic grows to 6 partitions, and A now hashes to partition 4. A:8 lands on
partition 4, which has no lag, and is read first: the mark of A goes to 8. Then A:5, A:6 and A:7 are
read on partition 1: below the mark, on a partition different from the stored one, outside the window.
They are discarded and reported as ordering violations.

Without a mark the same scenario is an interleaving, A:8 applied before A:5; with a mark it is a loss
of three events. Hence the prerequisite of HLD §3.4: the partition count of a topic grows only once
every consumer of it has drained the old partitions.

## 3. Why two modes

The inline mode costs almost nothing per event: one row per aggregate (ever seen, never removed, §12),
updated in the transaction the handler needs anyway. Its price is that the handler runs inside the Kafka poll loop, and the offset can only
advance past a record once that record is applied. Two consequences follow.

**A failure blocks the whole partition.** A partition carries many aggregates. Say it holds, in this
order, A:5, B:7, B:8. If the handler fails on A:5, the consumer retries A:5 and B:7 and B:8 wait, even
though B has nothing to do with A. Skipping A:5 is not an option: the next event of A would advance
the mark past it and A:5 would be lost.

**A slow handler slows the poll loop.** If processing a batch takes longer than
`max.poll.interval.ms`, the broker considers the consumer dead and rebalances the group.

The durable mode removes both by splitting receipt from processing. Receipt is quick and never fails
for business reasons, so the offset advances; the worker then orders the work per aggregate, not per
partition. In the example, A:5 waits with its retries while B:7 and B:8 are applied. The price is the
classic inbox (NServiceBus, Wolverine, §17.1): a write per message, a table that grows, its cleanup,
and one more hop of latency.

Most consumers only need deduplication, hence inline as the default and durable as an opt-in for the
cases above.

Between the two sits parallelism per aggregate inside a partition (§17.5): it removes the partition
wide blocking without a stored message per event, so it comes first on the roadmap, and the durable
mode stays for slow handlers and for the reordering strategies of Tandem's projection inbox (§15).

In the durable mode the mark moves on receipt, before the handler runs: it means "received", not
"applied". An event below the mark may still be pending or failed in the inbox table. A skip that
refuses an id, or a reset that lowers the mark, therefore says nothing about the stored messages, and
both need a definition of their own in that mode.

## 4. Recovery scenarios

The mark discards every `ce_id` it has already seen. That is what makes redelivery safe, and also what
makes reprocessing need an explicit act. The scenarios below separate the two.

### 4.1 Redelivery is free

**Offsets moved back.** An operator moves a consumer group back by a day. Every event of that day is
read again; those already applied are below their aggregate's mark and are discarded, the others are
applied. Moving back too far costs only reading time, never a wrong effect. The same holds when
Tandem's relay republishes rows from the outbox, for instance after the loss of a topic: same
`ce_id`, same outcome.

A whole partition can be rewound even when only one aggregate matters: the marks of the other
aggregates discard their events.

**Restore of the consumer database.** The consumer's database is restored to 02:00. The marks are in
that database, so they go back to 02:00 together with the effects: the two stay consistent. Moving the
offsets to any point before 02:00 re-applies exactly what the restore lost. A deduplication table kept
in another system (a cache, a separate store) would not move with the restore, and would discard the
events the restore needs back.

**Rebuilding a projection.** A read model has to be rebuilt from scratch. It runs under a new consumer
name, which has no marks, reads the topic from the start and applies everything. When it has caught up
the application switches to it, and the marks of the old name are deleted.

### 4.2 A poison event in inline mode

The handler fails on A:5 every time, because of a bug or an unexpected payload. In inline mode the
partition stops there (§3). There are two ways out.

- **Fix and redeploy.** The record is retried with the new code and applied. Nothing else to do.
- **Skip it.** The operator adds 5 to the skipped ids of A. On the next retry the conditional write refuses
  A:5, the consumer treats it as a duplicate and commits its offset: the partition moves on. No Kafka offset
  is touched by hand, and the skip goes through the same path as any duplicate.

The skip leaves the mark at 4, the last id applied, and the stored position alone, since no record was
applied. The retried A:5 sits at an offset above the stored one, so the diagnosis (§2.2) must be told that 5
was skipped, or it would call every legitimate skip an ordering violation, a critical signal: an id among the
skipped ones is an ordinary duplicate, as a republish is. When the `fail` policy holds an ordering violation
(HLD §4.1) the mark is already above the id, so the skip only adds it to the last N ids, and the retry passes.

A skip is a decision to lose the effect of A:5, so it is recorded with a reason. It cannot be undone by
simply replaying A:5 later: once A:6 is applied, A:5 is below the mark and out of order. Its effect, if
still needed, comes back as a business correction.

### 4.3 Reprocessing after a handler bug

A bug in the handler applied a wrong effect to the events of aggregate A from `ce_id` 120 onwards,
without failing. The fix is deployed, and the events must be applied again.

1. Stop the consumer.
2. Reset the mark of A to 119 (just below 120).
3. Move the offsets of A's partition back to before the event 120.
4. Restart. The consumer reads again: the events of A from 120 are above the mark and are applied; the
   events of the other aggregates are discarded by their marks.

The consumer is stopped first because a running one sees live events. Say A:140 arrives between the
reset and the rewind: it is above 119, so it is applied and the mark of A goes back to 140. The
rewound events 120 to 139 are then below the mark, at offsets already passed: certain redeliveries,
discarded without a word. Kafka asks for the same anyway, since it moves a group's offsets only while
the group is inactive (§4.4).

The handler must tolerate being applied again on a state that already saw those events: it sets the
state rather than incrementing it. That is a property of the application, which is why the contract
(HLD §4) names it.

The reset only lowers the mark. Only an applied event raises it.

The reset leaves the rest of the row consistent with the new mark. It removes from the last N ids
every id above 119: left there, an id such as 130 would later make a truly lost event with id 130
look like a republish once the mark passes it again. It also clears the stored partition and offset,
which belong to a record above the new mark. Until the next record is applied, the window alone
classifies.

After a reset, any record of A above the mark is applied, wherever it comes from: the rewound events,
but also a stray redelivery or a republish of an old event above 119. That is the point of the reset,
and the reason to scope it to the aggregates and ids that need it.

An alternative that needs no tool is a business correction: the producer publishes new events, with new
`ce_id`, that fix the state. In an event driven system it is often the cleanest path, since it keeps the
history and leaves the deduplication alone.

### 4.4 Why a Java API first, then REST and a CLI

The operations above write the marks, in the consumer's database. In an incident the people who need
them rarely have write access to a production database, and a hand written `UPDATE` leaves no trace of
who changed what and why. That is the reasoning behind Tandem's Admin API and `tandem-cli`, and it
applies here too.

Following Pareto, the first release offers a Java API: an application can expose it on its own
endpoints, and tests can use it. A REST Admin API with an OpenAPI contract, and a CLI over it, follow
once the operations are stable. The CLI talks only to the REST API, as `tandem-cli` does, so the audit
trail has a single entry point.

Kafka offsets stay with Kafka's own tools (`kafka-consumer-groups`): moving them requires the group to
be inactive, works the same for any consumer, and is already familiar to the people operating Kafka.

### 4.5 A regression of the producer's ids

The mark assumes that `ce_id` never goes back on the producer. Four events break it: the producer's
database is restored from a backup; it fails over to a replica with asynchronous replication, which
loses the last transactions committed on the primary and hands out their ids again; its outbox table
is recreated; or its identity sequence is reset. In each case new and different events get ids the
consumer has already passed.

Example: the producer `/orders/service` is restored to last night. Its outbox sequence goes back from
90,000 to 85,000. The consumer's marks for `order-1`, `order-2` and thousands of other orders sit
between 85,000 and 90,000. The next event of `order-1` gets id 85,001: below its mark, at a new
offset, not among its last N ids. It is discarded and reported as an ordering violation, and so are
the next events of every aggregate whose mark is above the restored sequence.

That is how a restore shows up: `order_violation.count` jumps across many aggregates of one
`ce_source` at once, from one moment on. An unserialized producer, by contrast, shows isolated
violations on aggregates written concurrently. A failover looks like the latter: it loses only the
last few transactions before the switch, so only the aggregates they wrote see reused ids, and the
signature of many aggregates at once does not show.

Not every reused id is reported, either. The window holds the last N ids of each aggregate. If
`order-1` was last applied with ids 89,990, 89,995 and 90,000, and a new, different event of
`order-1` gets the reused id 89,995, it is below the mark, at a new offset, and among the last N: the
diagnosis takes it for a republish by the relay, and discards it without a report. The window cannot
tell a reused id from a republished one; that is a limit, stated in HLD §3.5.

The ways out:

- **A bulk reset** of the marks of that `(consumer, ce_source)` to just below the first reused id
  (85,000 in the example). New events are applied again. The events between the restored sequence
  and the old marks that the consumer applied before the restore are gone from the producer, but
  still in the topic: a later rewind would apply them again as if they were new, so the rewind must
  stay after the reset point.

Either way out handles the events still to come, not those already discarded. Between the regression
and the reset, every new event with a reused id was discarded, and its offset committed. After the
reset they are replayed from the producer's outbox, where they still are, and the replay must reach
the consumer before any later event of the same aggregates: otherwise the later event raises the mark
again and the replayed ones fall below it. On Kafka, moving the offsets back to the first record with
a reused id, with the consumer stopped (§4.3), reads them again in order without a replay; the records
before that point are the old events, which must not be applied again.

Both ways of reading them again also hand over the new events that were above the old marks, already applied
in that interval: the reset lowered every mark of the source, and a new `ce_source` has none. They are applied
twice, after later effects of the same aggregate. Replaying only the discarded ones would not help, since they
would then be applied after the later events instead of before. So the consumer is stopped before the restored
producer writes, or the handler sets state, or the effects are undone first.

- **A new `ce_source`**, acting as an epoch: the producer is configured with a new source value
  (`/orders/service/2`), its events start with no marks, and the old marks stay as a record. It needs
  a change on the producer, and every consumer sees a new producer.

The consumer's own restore needs no tool (§4.1) because the marks go back with the effects. The
producer's restore is the opposite case: the producer goes back and the consumer does not.

### 4.6 A mark raised above the producer's ids

The mirror of §4.5: there the producer's ids go back below the marks; here one mark jumps above the
producer's ids. The mark cannot tell an id the producer wrote from one it did not: it compares numbers.

Example: the producer `/orders/service` is at id 90,000, and the mark of `order-1` is 89,990. Someone
sends a test message to the production topic, with `ce_source` `/orders/service`, `ce_subject`
`order-1` and an id copied from a timestamp, 1,732,000,000,000. The handler cannot parse its payload
and throws; after the configured attempts the error handler gives up, and `InboxSkipRecoverer` skips
it. The mark stays at 89,990 and the next real event of `order-1` is applied: the test message did no harm.

Now the handler accepts the payload. Its effect is written, and the mark goes to 1,732,000,000,000. The next
real event of `order-1`, id 90,010, is below the mark, at a new offset, not among the last N: an ordering
violation. So is every later one, for as long as the producer's sequence stays below the timestamp, which is
forever in practice.

**Why a skip does not raise the mark.** Raising it would be enough for a legitimate event that cannot be
processed, since its id is below the next one by construction. For a foreign one it would do the harm of an
applied record, by the operation meant to unblock the partition. The mark therefore says one thing, the
highest id applied, and a skip refuses one id.

**Why the skipped ids have a column of their own.** The last N ids already hold them, but only for a while:
with N at 8, a foreign event skipped and then read again after eight more events (a crash before the offset
was committed, offsets moved back) would be applied, and so would the first of nine events skipped in a row.
The column keeps an id for as long as it can matter, that is while it is above the mark. An id the mark has
passed is refused by the mark itself, so it is left out when the row is read, and leaves the column at the next
skip: a cleanup in the conditional write would be paid by every new event. The conditional write
compares the id with it: measured inside PostgreSQL, 1 µs more on a statement of 32 µs, and 8 bytes more per
aggregate.

Why bugs and human errors weigh more than attacks: a forgery needs write access to the topic, which
permissions on the topics restrict to the producer; a misconfiguration has it by definition. The usual
suspects:

- a message written by hand or by a test tool to a production topic;
- two services, or two environments, configured with the same `ce_source` and writing to one topic,
  each from its own sequence;
- an encoder or an envelope reader that maps the wrong attribute to the id, so that the id is a
  timestamp, an offset or a hash.

Why the stream bounds it: the key of the mark is `(consumer, source, stream, aggregate)`, and the
stream comes from the transport, never from the envelope (HLD §2.1). A record read from topic `orders`
can only touch marks of the stream `orders`, even if it claims another producer's `ce_source`. Hence
the difference between a topic of events, written by its owner alone, and a topic of commands, written
by every sender: on the second, one sender's bug can stop another sender's aggregates.

A skip that does not raise the mark is the first defense. The others go in layers, from the cheapest:

1. Say it: the violation's log carries how far the id is below the mark, so the case is told apart from
   a reordering at a glance.
2. Bind sources to streams: a consumer declares which `ce_source` values a stream may carry, and a
   record from another source is rejected before the mark is touched. It closes the misrouted record
   and the second producer sharing a topic, not the second producer sharing a `ce_source`.
3. A rejected record never moves the mark: it is passed over like an unreadable one, never skipped.
4. Guard the operator: the skip of an id far above the mark asks for confirmation and shows the distance.
5. Sign the id: only a signature that covers `(source, subject, id)` tells the producer's records from
   the others. Tandem's id is the outbox row id, assigned by the insert, which the producer cannot sign
   before writing; drawing it from the sequence before the insert would make it signable
   ([tandem-proposals §10](tandem-proposals.md#10-an-id-the-producer-can-sign)).

## 5. Observability

### 5.1 The critical signals

**A stuck partition.** In inline mode a poison event stops its partition (§4.2). Kafka's consumer lag
grows, but lag also grows under a traffic peak, and the two need opposite responses: a peak resolves
itself or needs more consumers, a poison event needs an operator. `stuck.age_seconds` separates them:
it is above zero only while the consumer retries the same record. It is the inline counterpart of
Tandem's `blocked.count`.

**An ordering violation.** It means a producer does not serialize its writers, so events may already
have been lost silently (§2). The producer cannot always see it (Tandem's `order_violation.count`
under-reports), and the consumer sees it from the other side. A non-zero value is a defect to fix at
the source, not noise to tune away. An offset rewind never raises it: a record at an offset the mark
has passed is a certain redelivery (§2.2). What can still raise it falsely is an operator's replay from
the outbox of an event older than the window, until Tandem marks its replays: read it next to the
replays run on the producer. A jump across many aggregates of one source at once points to a
regression of the producer's ids instead (§4.5).

By default the violating event is acknowledged: it is known to be lost, the offset advances, and the
only trace is a log line and a counter. The annotation tiers do not even see the outcome, since the
method simply does not run. That is a weak signal for a known loss, hence two decisions. The log level
is `ERROR`, as Tandem logs its own `order_violation`. And the policy on an ordering violation is a
setting: `discard`, the default, keeps the partition moving; `fail` makes `apply` throw, so the record
is retried and its partition stops, with `stuck.age_seconds` calling an operator, who resets the mark
to apply it or skips it to accept the loss (§4.2). `discard` stays the default because the violation is
probable, not certain: an operator's replay older than the window would otherwise stop a partition,
and stopping is a choice an application makes knowing its producers.

**An unrecorded skip.** A framework passed over a record whose attempt failed, without the recorded
skip: its effect is lost, and nothing else will say so (§6.3).

### 5.2 Why the aggregate id is never a tag

A tag multiplies the time series by the number of its values. Consumer names and producers are a
handful; aggregates are millions, and a tag on them would overload any metrics backend. The aggregate
id belongs where a single event is examined: logs and span attributes.

### 5.3 Traces continue the producer's

Tandem stores the `traceparent` of the business transaction with the outbox row and publishes it. The
consumer's span is a child of it, so one trace shows the request, the dwell in the outbox, the
publish, and the effect on the consumer. When the handler writes to its own Tandem outbox inside that
span, Tandem captures it in turn, and the next consumer continues the same trace.

A duplicate also gets its span, with the outcome `duplicate`: a redelivery is then visible inside the
trace of the event it repeats. A replay from Tandem's relay already starts a new trace linked to the
original (Tandem's tracing design), so a deliberate replay does not land in the trace of an old
request.

Sampling is decided by the producer and travels in the `traceparent`: an event whose trace was
sampled out stays unseen on the consumer too. Hence the rule that metrics, which sample nothing, are
the evidence of health.

## 6. Spring integration

### 6.1 Why on Spring Kafka, not on our own loop

A Spring application that consumes Kafka already has `@KafkaListener` methods, listener containers
with their concurrency, error handlers, dead letter topics and observation. A Spring tier built on
Tandem Inbox's own consumer loop would ask it to give all that up, or to run two consumer stacks side
by side. Adding the deduplication to the listener it already has costs one annotation.

What makes it possible is the order Spring Kafka already follows: the listener method returns, then
the container commits the offset. With `@Transactional` on the method, the database commit happens
before the return, so the effect and the mark are committed before the offset, as HLD §1 requires.

Spring and Quarkus both build on the framework's listener containers, so the library's own loop
serves only applications without a framework. Those applications can already use the plain tier,
`Inbox.apply` inside their own transaction, from their own poll loop, as Tandem's guide shows them.
Hence the order of the increments: the plain tier first, because it is the core every other tier
calls; Spring Kafka second, because it is where most consumers are; `tandem-inbox-kafka` later. Its
reason to exist is what a framework container cannot do: process the aggregates of one partition in
parallel and commit the highest continuous offset (§17.5), which needs the library to own the loop.

### 6.2 Why the mark goes through the transaction manager's `DataSource`

Spring binds the JDBC connection of a transaction to the thread. `DataSourceUtils` returns that same
connection, so the mark update is one more statement of the application's transaction, whether the
handler writes with `JdbcTemplate`, JPA or jOOQ. With JPA the transaction manager must expose its
connection for the `DataSource` (Spring's `JpaTransactionManager` does when it is given one). A mark
written on a different connection would commit apart from the effect, and the guarantee would be gone
without any error: hence the fail fast when no transaction is active.

### 6.3 Why the error handler matters

Spring Kafka's `DefaultErrorHandler`, by default, makes ten attempts with no pause and then hands the
record to a recoverer that logs it and moves on. For most listeners that is a reasonable default. For
an inbox it is the worst case: A:5 is skipped without a trace, A:6 is applied and raises the mark, and
A:5 can no longer be applied (§4.2). The skip happened, but nobody decided it.

The autoconfiguration therefore provides an error handler only when the application has none, with
the inline behaviour: retry without limit, with backoff, and the `stuck.age_seconds` gauge to call an
operator. An application that prefers to skip after N attempts uses `InboxSkipRecoverer`, which turns
the skip into the recorded decision of [HLD-recovery §2](HLD-recovery.md#2-operations), optionally with a dead letter topic. An application
that already defines its own handler keeps it: following Tandem, the library does not override the
application's choices.

Keeping the application's handler is safe to state only if a silent skip does not stay silent. The
library sees every record that reaches the inbox, so it can tell when one was passed over. Per
partition, in memory, it remembers the record whose last attempt failed. A failed attempt is not only
a handler that throws: with JPA many failures (a constraint, an optimistic lock) surface at flush or
commit, after the handler returned. The library therefore also remembers a record whose transaction
completed without committing, through the completion callback (§19.5). Example: A:5 fails on
partition 2. The next record the library sees on partition 2 is A:5 again (a retry), or B:7. If it is
B:7, the library reads the mark of A: still below 5, so A:5 was neither applied nor skipped through
the recorded skip, and something between the listener and the container skipped it:
`unrecorded_skip.count` rises and a `WARN` line names A:5 (§19.4).

It is a detection, not a prevention: A:5 is already lost when it fires, and an operator decides what
to do (reapply it with a reset, or accept the loss). The memory is not durable: a restart forgets the failed record, and a skip across a restart goes unseen.
Making it durable would add a write per failure for a signal, against the Pareto rule.

The same mechanism serves every integration, with one posture: the library's own defaults never skip
silently, a configuration that is certain to skip is refused where it can be seen before start
(Quarkus at build time, §9.2), and whatever remains is detected and reported.

### 6.4 One span, not two

With observation enabled, Spring Kafka opens a span for each record the listener receives, already a
child of the `traceparent` in the headers. A second span opened by Tandem Inbox would duplicate it.
Adding the outcome (`applied`, `duplicate`, ...) and the ids to the existing span keeps one span per
record, as [HLD-observability §3](HLD-observability.md#3-traces) asks.

## 7. RabbitMQ

### 7.1 What changes from Kafka

The mark relies on two properties Kafka gives for free: one consumer per partition, so the events of
an aggregate are applied in order, and a log that can be read again. RabbitMQ gives neither by
default. Tandem's relay publishes each aggregate in order on RabbitMQ too, but the order the consumers
observe is the topology's business (Tandem's `tandem-rabbitmq` design states this plainly). Hence the
prerequisite of [HLD-rabbitmq §2](HLD-rabbitmq.md#2-prerequisite-one-consumer-at-a-time-per-aggregate), the twin of the serialized writers on the producer side: one breaks the
order before the broker, the other after it, and the consumer sees both the same way.

Example: two consumers share a queue without single active consumer. A:5 goes to the first, A:6 to
the second, which commits first. The mark of A is 6; A:5 arrives with `5 <= 6`, outside the last N
applied, and is discarded and reported as an ordering violation. Without the diagnosis it would be
discarded as a duplicate, and lost.

### 7.2 Why retry in place, never requeue

A consumer with prefetch holds, say, A:5, A:6 and A:7 in its buffer. The handler fails on A:5:

- with a `nack` and requeue, RabbitMQ puts A:5 back in the queue, but A:6 and A:7 are already in the
  consumer's buffer and are applied first. The mark reaches 7, and A:5, when it comes back, is below
  it: lost;
- retrying A:5 in place, without acknowledging it, keeps everything behind it waiting, exactly as the
  Kafka inline mode does.

Requeue has a second risk: on quorum queues every redelivery counts against the queue's delivery
limit, and past it the broker drops or dead letters the message on its own, a skip that nobody
decided. A message retried in place is delivered once.

Spring AMQP needs the same care: its default listener rejects with requeue on an exception and
prefetches 250 messages, the combination of the first case.

### 7.3 Why the replay comes from the outbox

A classic or quorum queue deletes a message once it is acknowledged. There is no offset to move back,
so the recovery scenarios that rewind Kafka (§4.1) have to read the events from elsewhere: the
producer's outbox, through Tandem's replay, as long as the rows are retained. The mark makes this
safe in the same way, since a replayed event keeps its `id`. The retention of the producer's outbox
becomes part of the consumer's recovery plan, and is worth stating in a RabbitMQ deployment.

RabbitMQ streams do keep a log with offsets, and would bring back the Kafka model; they are left as an
open question.

## 8. Stores

### 8.1 Why it is easier than on the producer side

Tandem's relay is hard to port: it claims rows concurrently with `SKIP LOCKED`, keeps the head of each
aggregate's chain, holds leases. Each of those needs a specific database feature, and MySQL alone
needed a different claim and a different isolation level. The inline inbox needs none of them. Its
whole interaction with the store is one conditional write in the application's transaction:

```sql
INSERT INTO tandem_inbox_mark (consumer, source, stream, aggregate_id, mark, recent_ids, ...)
VALUES (:c, :s, :t, :a, :id, ARRAY[:id], ...)
ON CONFLICT (consumer, source, stream, aggregate_id) DO UPDATE
   SET mark = excluded.mark, recent_ids = ..., ...
 WHERE tandem_inbox_mark.mark < excluded.mark
```

One statement, for the first event of an aggregate and for every later one. On PostgreSQL, `ON
CONFLICT DO UPDATE` locks the conflicting row even when its `WHERE` is false. When the statement
changes no row, the event is not new, and the store reads the row, already locked by the statement,
to report the mark, the last N ids and the position to the core. A duplicate therefore writes no data
but holds a row lock until the transaction ends.

The two statement form it replaces, an `UPDATE ... WHERE mark < :id` plus an insert when no row
matched, is wrong twice. An `UPDATE` that matches no row locks nothing, so a duplicate would be judged
on a row another transaction may be changing. And on the first event of an aggregate, two consumers
that both find no row both insert: the second insert conflicts, and reading that conflict as a
duplicate loses an event whenever the second id is the higher one; the update has to run again.

Two consumers that briefly process the same record (a rebalance) are then serialized by the row lock,
or by the primary key on the first event. What differs between relational dialects is the upsert
syntax, and whether the dialect locks a row its upsert did not change, which each dialect's LLD has to
establish.

**What was verified.** The statement was run against PostgreSQL 14.22 while designing, with two
sessions stepped by hand through each interleaving. The same cases are now the integration tests of
`tandem-inbox-jdbc` (`ConditionalWriteConcurrencyIT`, `ConditionalWriteLoadIT`), which pass on
PostgreSQL 14, 16 and 18:

- A duplicate upsert returns no row and leaves the row locked: a `SELECT ... FOR UPDATE NOWAIT` from
  another session fails. After a bare `UPDATE` that matched nothing, the same `NOWAIT` succeeds.
- First event of an aggregate, the first session inserts id 5 and does not commit. A second upsert
  waits. After the commit it advances the mark with id 6, and sees a duplicate with id 4. After a
  rollback it inserts its own row.
- The two statement form, in the same race with id 6: the `UPDATE` changes nothing, the insert waits
  and then changes nothing either, although 6 is above the mark 5. Only running the update again
  applies it.
- An existing row and the same record on two consumers: the second waits, then sees a duplicate; if
  the first rolls back, the second applies.
- Under `REPEATABLE READ` and `SERIALIZABLE` the waiting transaction fails with `could not serialize
  access due to concurrent update`, on an existing row and on the first event alike.
- The skip and the reset of HLD-recovery §2, as single updates: a skipped id is in the window and its
  retry is a duplicate; a reset trims the window in order and clears the position.

Then under load: 32 clients, 20 aggregates, 48,000 transactions carrying increasing ids delivered out
of order, each one the upsert followed, when it advanced, by an insert in an effect table. About
41,000 effects were applied, none twice, none out of id order within its aggregate; every mark was
the highest id applied and every window the last 8 ids applied.

**What a duplicate costs.** The row lock is not free: it changes the row's header, so a duplicate
writes about 100 bytes of WAL and its transaction, otherwise read only, has to flush at commit. A
guarded form avoids it: the same statement first reads the mark, and feeds the upsert no row when the
mark is already at or above the id.

```sql
WITH cur AS (SELECT mark, recent_ids, last_partition, last_offset FROM tandem_inbox_mark WHERE ...),
     up  AS (INSERT INTO tandem_inbox_mark AS m (...)
             SELECT ... WHERE NOT EXISTS (SELECT 1 FROM cur WHERE mark >= :id)
             ON CONFLICT (...) DO UPDATE SET ... WHERE m.mark < excluded.mark
             RETURNING 1)
SELECT (SELECT count(*) FROM up) AS advanced, cur.* FROM (SELECT 1) one LEFT JOIN cur ON true
```

It is sound because a mark only grows on the event path: one found at or above the id cannot be below
it a moment later, so that reading needs no lock (a reset is the exception, and it runs with the
consumer stopped, §4.3). When the mark read is below the id, the upsert runs with the same
serialization as before; a transaction that then loses the race changes no row and reads the mark
again. The same load test passes with this form.

Indicative numbers, one client on a laptop, prepared statements, 20,000 transactions each:

| | Plain upsert | Guarded form |
|---|---|---|
| A duplicate (plain: the upsert, then the read) | 0.33 ms, about 100 bytes of WAL | 0.17 ms, no WAL |
| A new event | 0.30 to 0.32 ms | 0.36 ms |

The plain form stays the design, since a new event is the common case, and the choice is left to the
benchmark on the reference host (HLD-data-model §5): a consumer that re reads whole topics often
would rather have the guarded form.

### 8.2 Why the mark follows the effect

The guarantee rests on one atomic commit of effect and mark. A mark kept in a faster store (Redis, a
cache) while the effect goes to the database is the double write the library exists to remove: a crash
between the two either loses the effect or applies it twice. The store is therefore never a choice of
the library, only of the application.

### 8.3 Why two shapes

A relational database, MongoDB on a replica set and DynamoDB all offer transactions across records,
so the mark can be a record of its own and the library writes it without the handler noticing.

Not every store does, and even where it does a transaction has a price (DynamoDB charges a
transactional write double). The alternative is to put the mark inside the aggregate's own record and
make the handler's write conditional. On MongoDB:

```javascript
db.orders.updateOne(
  { _id: "A", $or: [ { "inbox.billing.mark": { $exists: false } },
                     { "inbox.billing.mark": { $lt: 42 } } ] },
  { $set: { status: "PAID", "inbox.billing.mark": 42 } })
```

One write, atomic on a single document, no transaction. A `matchedCount` of 0 means a duplicate, or a
missing document, which the library tells apart with a read. The `$exists` branch covers the first
event of an aggregate, since `$lt` never matches a missing field.

The price is that the application writes the condition: the library can supply it, not hide it. And
the effect must land on the aggregate's record; an event that updates two documents needs the separate
shape. Cassandra's lightweight transactions work the same way within one partition, and allow nothing
else.

The embedded shape is deferred to a distinct, later API, designed with the document and key value
stores, instead of shaping the core port from increment 1. It changes who writes the mark: the
application's own write carries the condition, so the handler contract becomes a different contract.
It needs the application to register where its marks are, for every operation and bulk selector. And
it puts the window of recent ids inside domain records, beside the business fields. That is a high
cost on the core for stores planned last; designing the core on the separate shape keeps increment 1
small, and the embedded API can wrap the same deduplication decision when its stores come.

### 8.4 Why the durable mode stays relational

The durable mode turns the inbox table into a queue that several workers consume. That is the
relay's problem again, on the consumer side: concurrent claims without double processing, which
relational stores solve with `SKIP LOCKED` (PostgreSQL, MySQL 8, Oracle) or `READPAST` (SQL Server).
Document and key value stores would need a claim protocol of their own, for a mode that is already
opt-in.

## 9. Quarkus integration

### 9.1 Why on SmallRye Reactive Messaging

A Quarkus application consumes Kafka or RabbitMQ through `@Incoming` methods and SmallRye connectors,
as a Spring application does through `@KafkaListener` (§6.1). The same reasoning applies: add the
deduplication to the method it already has, rather than ask it to run a second consumer stack. A
bonus of the SmallRye model is that one integration covers both transports.

The guarantee rests on the same order as on Spring: the interceptor commits the JTA transaction when
the method returns, and only then does the connector acknowledge the message. The Agroal `DataSource`
is enlisted in that transaction, so the mark and the application's Hibernate writes commit together.

### 9.2 Why some failure strategies are refused

SmallRye's failure strategies are reasonable defaults for most consumers, and each of them has to be
read with the mark in mind. Example: A:5 fails, A:6 and A:7 follow.

- `ignore` acknowledges A:5 and goes on: A:6 raises the mark, A:5 is gone without a record. It is the
  silent skip of Spring Kafka's default handler (§6.3).
- `delayed-retry-topic` moves A:5 to a retry topic and goes on: A:6 and A:7 are applied. If the retry
  topic were a stream of its own, A:5 would find no mark there and be applied out of order, silently.
  Read under the stream of its origin topic (§2.4), it comes back below the mark and is reported, but
  it is lost all the same. It is the requeue problem of RabbitMQ (§7.2) in another form.
- `fail` stops the channel. Nothing is lost; the application turns unhealthy and an operator, or the
  orchestrator, steps in. It is the closest to the inline behaviour.

Refusing the first two at build time is a Quarkus advantage: the extension sees the channel
configuration before the application starts, so the mistake never reaches production. It is not a
different posture from Spring's, where the application's error handler cannot be judged before it
runs: on both, a skip that escapes the configuration checks is caught by the detection of unrecorded
skips (§6.3).

### 9.3 Why imperative first

Most Quarkus applications that write to a relational database do it through Hibernate ORM and JTA.
The reactive stack (Hibernate Reactive, Mutiny) has no JDBC connection to enlist: its transaction
lives on a Vert.x SQL connection, and the mark would need a non blocking store of its own. It is a
real use case, for a later increment.

## 10. Documentation and adoption

### 10.1 Why four channels

Each serves a different moment. Javadoc answers "what does this method do" inside the IDE. The guide
answers "how do I do this task", from a first setup to a reprocessing at night. The site answers
"should I look at this at all". The skill answers "do it in my code". Mixing them is how documentation
rots: a guide that restates the HLD drifts from it, a site that documents features goes stale on the
first release. Hence the rule borrowed from Tandem: each channel links to the source, none copies it.

### 10.2 Why one site with Tandem

A reader looking for an outbox usually needs the consumer side as well, and Tandem's own guide already
tells consumers to remember the events they processed. Tandem Inbox is the answer to that sentence.
Two sites would split one story; a section of Tandem's site keeps it whole. The price is waiting for
Tandem to leave its release candidate before touching its repository.

### 10.3 Why the skill matters more here

On the producer side the hard decisions are few and well known. On the consumer side the dangerous
ones are in the framework defaults, and look harmless: an error handler that skips after ten
attempts, a failure strategy called `ignore`, a requeue. A person following the guide has to know
where to look; a skill that reads the listener's configuration finds them. The brownfield case adds
the cutover from an existing processed table, a one off step where a mistake loses or reapplies
events.

### 10.4 Why a 3D view, and why a track

The 2D panel explains with text: rows, marks, a log. What it does not show at a glance is the shape of
the mark: a number that only grows, has no ceiling, and turns every event at or below it into a
duplicate. A tank with a water level was tried first and dropped: a tank has a rim, the mark does not,
and fitting it in needed a scale that scrolls. A numbered track with a flag says the three things
directly: the track goes on, the flag only moves forward, and "past the flag or not" is the whole
decision. It also makes the worst human error visible, a test message applied with an id far above the producer's: the
flag leaves the track and everything that arrives lands behind it, with no error anywhere.

The 3D view is a companion, not a replacement: the 2D stays the default because it is lighter, runs with
no library and reads better on a phone. Three.js is served from the site rather than a CDN so that the
site keeps loading nothing from third parties, and is fetched only when a reader opens the 3D view.

## 11. Benchmarks

### 11.1 What there is to measure

The inline mode adds one conditional write to a transaction that already exists, on a row that a
single consumer touches. The expected overhead is small, and the claim of the README rests on it:
"an inbox that stores no messages". A claim of this kind is worth a number, measured against
the two alternatives a reader would consider: no deduplication at all, and the classic processed
messages table. The second comparison matters most over time: the classic table grows with every
message and is cleaned up after a retention window; the marks grow with the aggregates ever seen, and
are never removed. Which one ends up larger depends on how long the aggregates live (§12), so the
benchmark measures both shapes of traffic instead of assuming the answer.

### 11.2 Why end to end with Tandem

The guarantee a user cares about is "each business event has its effect once", and it spans two
libraries: Tandem delivers at least once, Tandem Inbox removes the extra copies. Only the whole chain
under failures (a relay failover that republishes, a consumer that crashes after its commit) shows that
the two halves fit. The same harness verifies the diagnosis: reorders injected on purpose on the
producer must appear, one by one, in the consumer's `order_violation.count`.

## 12. Data model

**Why a list of recent ids in the mark's row.** The diagnosis needs the last N ids of an aggregate at
the moment an event falls below the mark: the ids applied, and the ids an operator skipped (§4.2).
Keeping them in the same row costs nothing more: the upsert that advances the mark rewrites the row
anyway, and a duplicate is judged with the row the upsert already locked (§8.1). A separate table
would add a write per event.

**Why the marks have no retention yet, and what it costs.** The marks are one row per aggregate ever
seen, never removed. That is cheaper than a processed messages table when aggregates live long and
receive many events, and not otherwise. Example: orders with 4 events each, at M events a day. A
processed table with a 7 day retention holds about 7M rows, steadily. The marks gain M/4 rows a day
and never lose one: after 28 days they match the processed table, and they keep growing. A retention
of the marks is possible: a mark idle for longer than both the topic's retention and the producer's
outbox retention can no longer meet a redelivery from either. The compromise is the one other
libraries accept with their windows (§17.1): an event replayed from a longer lived copy after that
would be applied again. It is left as an open question until the benchmark (HLD-benchmark §2) says
how much it matters.

**Why one audit table for every operation.** A reset, a skip and a delete are all decisions taken by
a person on the marks. An operator investigating why an event never had its effect needs all three in
one place, in order, with who and why. The skip is only the most common kind.

**Why the library never creates tables.** Tandem's rule: schema changes go through the application's
migration tool, reviewed like any other, never as a side effect of starting a process. The schema
version check at startup turns a forgotten migration into a clear error instead of a failed statement
under load.

## 13. API stability

Tandem Inbox has more configuration surface than code an application calls: an annotation, a few
properties, metric names in dashboards and alerts. An alert on `tandem.inbox.stuck.age_seconds` breaks
as surely as a renamed method, and without a compiler to tell. That is why names and defaults are
frozen with the Java API, as Tandem does, and why the guarantee itself is listed: a release that
quietly weakened the exactly once effect would pass every gate.

## 14. Envelopes

Tandem's envelope is a port, and its raw passthrough envelope already ships. A consumer that assumed
CloudEvents headers would silently find no identity on a raw record. The raw envelope also carries
less: no source, since `tandem-id` alone identifies the row within one producer database, and on AMQP
not even the aggregate, since the AMQP lift does not transmit the key. Hence a source from
configuration, and no raw reader on AMQP. For a custom envelope, the reader is the application's: the
contract suite checks the two properties the mark needs, an id stable across republishes and increasing
per aggregate, which a reader mapping some other field (a UUID, a timestamp) would break.

## 15. Relationship with Tandem

Tandem's causal ordering design reached the same conclusion from the other side: a consumer that needs
a guarantee the broker cannot give keeps a durable inbox in its own database, mirroring the outbox. It
called it `tandem-projection`, with a `tandem_inbox` table. Two inboxes for one family would duplicate
the hardest parts (claims, retention, operations) and confuse users about which to pick. Reordering is
a property of the drain, not a different product: the durable mode applies per aggregate by `ce_id`,
and the same drain can order by `ce_seq` or by Lamport clock. Settling it now, while neither exists,
costs one paragraph in each design; settling it after both ship would cost a migration.

## 16. Testing

The question an adopter cannot answer by reading the handler is whether it is correct under
redelivery: an effect outside the transaction (an email, an HTTP call) is applied again after a crash
between commit and acknowledgement, and only a test that crashes there shows it. `Redelivery` makes
that test one line. The contract suites serve the other audience: a store adapter or an envelope reader
written outside this repository is held to the same properties as ours.

## 17. Prior art

Tandem Inbox combines two known techniques: recording each processed message in the transaction of
its effect, as messaging libraries do, and a high-water mark with a window of recent values, as
transport protocols do.

### 17.1 Consumer-side deduplication in messaging libraries

| Source | What it stores | Same transaction as the effect | Cleanup |
|---|---|---|---|
| *Enterprise Integration Patterns*, Idempotent Receiver [1] | Two options: remove duplicates explicitly, or give the message idempotent semantics. | Not described | Not described |
| microservices.io, Idempotent Consumer [2] | A `PROCESSED_MESSAGES` row per `(subscriberId, messageID)`, or the ids inside the business entities. | Yes: a duplicate insert fails on the key and the transaction rolls back. | Not described |
| Eventuate Tram [3] | A `received_messages` row per `(consumer_id, message_id)`. | Yes: the insert and the handler run in one transaction. | Not described |
| NServiceBus outbox [4] | The incoming message id, scoped to the endpoint. | Yes | SQL persistence: 7 days by default (`KeepDeduplicationDataFor`). |
| Wolverine durable inbox [5] | Each incoming envelope, by id. | No: the envelope is stored on receipt, before the handler. | Kept 5 minutes after handling by default (`KeepAfterMessageHandling`). |

All of them store message identities, and the state grows with the number of messages: hence the
retention window, and duplicates older than it pass. None of their documents describes a per-sender
or per-aggregate high-water mark.

### 17.2 High-water mark with a window of recent values

**Kafka idempotent producer.** The broker keeps, for each producer id and partition, the metadata of
the last 5 batches (`NUM_BATCHES_TO_RETAIN` in `ProducerStateEntry` [6]); that is why idempotence
requires `max.in.flight.requests.per.connection <= 5` [7]. A batch whose sequence range matches a
retained one is not written again and the original offsets are returned; a sequence that skips ahead
raises `OutOfOrderSequenceException` [8]. The guarantee holds within one producer session: a producer
restarted without `transactional.id` gets a new producer id [9]. This is the case Tandem's relay is in,
and why the consumer has to deduplicate.

**IPsec anti-replay window.** RFC 4303 §3.4.3 [10] keeps the highest validated sequence number and a
sliding window below it. A number in the window already seen is a replay and is rejected; one not yet
seen is a late packet and is accepted; one older than the window is rejected. The window advances only
after the packet's integrity check. RFC 6479 [11] gives an implementation without bit shifting, and
DTLS 1.3 borrows the same procedure (RFC 9147 §4.5.1 [12]).

### 17.3 What Tandem Inbox takes, and what it changes

- **From the libraries**: the progress marker is written in the transaction of the effect.
- **From Kafka and IPsec**: one number per sender instead of one row per message, plus a short window
  of recent values to tell a repeat from something else.
- **Per aggregate, not per sender**: the aggregate is Tandem's unit of order, so it is the unit of the
  mark.
- **Explicit ids, not a bitmap**: `ce_id` has gaps, so the window holds the ids themselves rather than
  offsets from the mark.
- **The window only diagnoses**: IPsec accepts a late packet because packets have no order to keep.
  Here a late event would be applied out of order, so it is discarded and reported (HLD §3.2, and §2.2 above).
- **Durable state**: the mark lives in the consumer's database and survives restarts, unlike the
  Kafka producer's session.

### 17.4 Similar projects compared

Projects that solve the same problem, or a neighbouring one, with some adoption. Node.js and Python
have no consumer side library of comparable use: their projects are young or tutorials.

| Project | Language | Approach | Pro | Con |
|---|---|---|---|---|
| Offsets stored in the consumer's database [13] | Any (Kafka) | The next offset of each partition, written in the transaction of the effect; the consumer seeks to it on assignment. | One row per partition, no library needed. | Removes Kafka's redeliveries, not the producer's: a relay that republishes creates new offsets. Breaks when the topic is rewritten or repartitioned. Needs a rebalance listener. |
| Spring Integration, Idempotent Receiver [14] | Java | A `MetadataStore` keyed by an expression on the message. | Generic, ready in Spring. | A key per message, growing; transactional only if the store shares the effect's `DataSource`; marks a duplicate but does not diagnose. |
| Axon Framework, tracking processors [15] | Java | A token per processor segment, stored with the projection in one transaction. | Replay is first class: reset the tokens, handlers see the replay status, `@DisallowReplay` excludes some. | Tied to Axon's event store; the token tracks a stream position, not a business identity. |
| Eventuate Tram [3] | Java | A `received_messages` row per message. | Simple, transactional. | Grows with messages, no cleanup described. |
| NServiceBus [4], MassTransit [16] | .NET | The message id per endpoint, in the outbox's transaction; MassTransit also locks the message by id. | Integrated with their outbox: incoming and outgoing messages in one transaction. | A row per message, kept for a window (7 days, `DuplicateDetectionWindow`); older duplicates pass. |
| Wolverine [5] | .NET | Every envelope stored on receipt, then handled. | Durable inbox with retries, like our durable mode. | The cost of a stored message for every event. |
| Brighter [17] | .NET | An inbox per handler, with `OnceOnly` and a choice between `Warn` and `Throw` on a duplicate. | Configurable reaction to a duplicate. | Not transactional as of V9: the inbox write is outside the handler's transaction. |
| Watermill, `Deduplicator` [18] | Go | Keys in an expiring repository. | Simple middleware. | Requires expiry by design; not in the effect's transaction. |
| Confluent Parallel Consumer [19] | Java | Not a deduplicator: processes different keys of one partition in parallel, keeping order per key; tracks completed offsets in the commit metadata. | Removes head of line blocking without more partitions. | Complex offset encoding with size limits. No longer maintained: its README points to Kafka's share consumers [19]; an active fork by one of its authors continues it (v0.6.0.0, September 2026) [22]. |
| Karafka, Virtual Partitions [21] | Ruby | The same idea: virtual partitions inside a partition, by key; commits the highest continuous offset. | Per key order with parallelism, in a widely used Ruby client. | Commercial (Pro); an error in one virtual partition affects the whole partition. |
| Kafka share groups (KIP-932) [23] | Kafka | Queue semantics: records of a partition spread across consumers. | Scales past the partition count. Production ready on the broker since Kafka 4.2 (February 2026) [24]; some clients (librdkafka) still mark it as preview. | Only a batch is in offset order; redeliveries arrive after later records. No order per key: incompatible with a high-water mark, so not a replacement for Parallel Consumer here. |

Where Tandem Inbox stands: it is the only one whose state grows with the aggregates rather than the
messages (one row per aggregate ever seen, never removed, which outgrows a retained message table
when aggregates are short lived, §12), and the only one that tells a duplicate from an ordering
violation. It does not have, yet,
replay awareness in handlers (Axon), a reaction policy for duplicates (Brighter), or parallelism
inside a partition (Parallel Consumer, Karafka).

### 17.5 What to consider taking: parallelism per aggregate inside a partition

The inline mode processes a partition one record at a time ([HLD-modes](HLD-modes.md)). A slow or
failing event therefore holds back every aggregate behind it, and the only way out today is the
durable mode, with a stored message per event. Parallel Consumer and Karafka show a third way: keep
order per key, not per partition, and process different keys of one partition in parallel.

The high-water mark makes this much simpler than it is for them. Their hard part is the offset: after
a crash, records completed beyond the lowest unfinished one must not be processed again, so they
encode the completed offsets in the commit metadata, within its size limit [20]. With a mark per aggregate
none of that is needed: commit the highest continuous offset, and after a crash the records completed
beyond it come back as duplicates and are discarded by their marks. The deduplication the library
already does turns their most complex piece into a non problem.

Example: a partition holds A:5, B:7, A:6, C:9. A:5 is slow. B:7 and C:9 are applied in parallel; A:6
waits behind A:5, since they share the aggregate. The committed offset stays before A:5 until it
completes. If the consumer crashes, B:7 and C:9 are read again and discarded.

What it costs: a pool of workers and database connections per consumer, a lock per aggregate in
memory, a bound on how far ahead of the committed offset the consumer reads, and care on rebalance
(work in flight on a revoked partition is abandoned, and its redelivery is harmless). It sits
between the two modes, as the parallel mode of [HLD-modes](HLD-modes.md), placed on the roadmap
before the durable mode: no stored message, no partition wide blocking. The key must be the aggregate
id (`ce_subject`), not the Kafka key, in case a producer keys by something else.

It keeps the offset comparison of the diagnosis (§2.2) valid: records are taken out of partition order
only across aggregates, so the records of one aggregate are still applied in offset order, and the
offset stored with its mark is still the highest it has applied.

### 17.6 References

1. Hohpe, Woolf, *Enterprise Integration Patterns*, Idempotent Receiver:
   <https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html>
2. Richardson, Idempotent Consumer:
   <https://microservices.io/patterns/communication-style/idempotent-consumer.html>
3. Eventuate Tram, `SqlTableBasedDuplicateMessageDetector`:
   <https://github.com/eventuate-tram/eventuate-tram-core/blob/master/eventuate-tram-consumer-jdbc/src/main/java/io/eventuate/tram/consumer/jdbc/SqlTableBasedDuplicateMessageDetector.java>
4. NServiceBus outbox: <https://docs.particular.net/nservicebus/outbox/> and
   <https://docs.particular.net/persistence/sql/outbox>
5. Wolverine durability and idempotency: <https://wolverinefx.net/guide/durability/> and
   <https://wolverinefx.net/guide/durability/idempotency>
6. Apache Kafka, `ProducerStateEntry`:
   <https://github.com/apache/kafka/blob/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java>
7. Apache Kafka, `ProducerConfig`:
   <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java>
8. Apache Kafka, `ProducerAppendInfo`:
   <https://github.com/apache/kafka/blob/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerAppendInfo.java>
9. KIP-98, Exactly Once Delivery and Transactional Messaging:
   <https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging>
10. RFC 4303, IP Encapsulating Security Payload, §3.4.3: <https://www.rfc-editor.org/rfc/rfc4303#section-3.4.3>
11. RFC 6479, IPsec Anti-Replay Algorithm without Bit Shifting: <https://www.rfc-editor.org/rfc/rfc6479>
12. RFC 9147, DTLS 1.3, §4.5.1: <https://www.rfc-editor.org/rfc/rfc9147#section-4.5.1>
13. Storing offsets outside Kafka, with a rebalance listener:
    <https://docs.axonops.com/data-platforms/kafka/application-development/consumers/offset-management>
    and <https://github.com/tyamashi-oss/kafka-consumer-side-offsetstore>
14. Spring Integration, Idempotent Receiver:
    <https://docs.spring.io/spring-integration/reference/handler-advice/idempotent-receiver.html>
15. Axon Framework, tracking event processors and replay:
    <https://www.axoniq.io/blog/demystifying-tracking-event-processors-in-axon-framework> and
    <https://www.axoniq.io/blog/axon-framework-4-6-0-replay-context-propagation>
16. MassTransit, transactional outbox and inbox:
    <https://masstransit.io/documentation/patterns/transactional-outbox>
17. Brighter, inbox support:
    <https://brightercommand.gitbook.io/paramore-brighter-documentation/outbox-and-inbox/brighterinboxsupport>
18. Watermill, router middleware: <https://pkg.go.dev/github.com/ThreeDotsLabs/watermill/message/router/middleware>
19. Confluent Parallel Consumer, README ("no longer maintained"):
    <https://github.com/confluentinc/parallel-consumer>
20. Conduktor, "Kafka partitions are the wrong ordering abstraction, keys are" (the commit offset
    problem of key level parallelism):
    <https://www.conduktor.io/blog/kafka-partitions-are-the-wrong-ordering-abstraction-keys-are>
21. Karafka, Virtual Partitions: <https://karafka.io/docs/Pro-Virtual-Partitions>
22. Parallel Consumer, maintained fork: <https://github.com/astubbs/parallel-consumer>
23. KIP-932, Queues for Kafka (ordering and redelivery):
    <https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka>
24. Apache Kafka 4.2.0 release announcement:
    <https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/> and upgrade
    notes: <https://kafka.apache.org/42/getting-started/upgrade/>
25. Spring for Apache Kafka, Kafka Queues (share consumer), acknowledgement modes:
    <https://docs.spring.io/spring-kafka/reference/kafka/kafka-queues.html>
26. Apache Kafka, broker configuration (`group.share.record.lock.duration.ms`):
    <https://kafka.apache.org/41/configuration/broker-configs/>

## 18. Why the design stops at the first release

The design grew in breadth (fifteen modules, eleven increments) while its core, the contract with the
application and the ports, was still a TODO. Every later topic leans on that core: a topic designed in
detail before it constrains it in directions nobody has tested, as the embedded shape did (§8.3). The
detailed design therefore covers the increments up to the first release, and everything after it is a
roadmap of one line per item. Its topic files keep their content as the direction taken so far, marked
as such, so that the research is not lost and nothing in them reads as committed. The contract and
the ports come first, before any topic is extended.

## 19. The contract and the ports

### 19.1 Why the transaction is ambient

The handler's writes and the mark must share one transaction, and three kinds of caller reach it in
three ways: Spring binds it to the thread, Quarkus enlists the datasource in JTA, a plain Java
application holds a `Connection`. Two designs were possible. Passing a transaction object,
`apply(event, tx, handler)`, ties the core to one store's notion of it (a `Connection`, a Mongo
`ClientSession`), or makes `Inbox` generic on it, and a Spring or Quarkus caller has no such object to
pass. Treating the transaction as ambient gives one signature for every caller, and it is what
Tandem's write side already does: `OutboxRepository.insert` runs "within the caller's transaction",
with no parameter.

The price is that the call can be made with no transaction at all, and under autocommit the mark
would commit apart from the effect without any error. Hence the fail fast: the `TransactionContext`
is asked first, and a missing transaction is an exception, never a degraded mode.

A plain Java application needs something to make its transaction ambient. `JdbcTransactions` is that
piece: it opens a connection, binds it to the thread for the unit of work, and commits or rolls back.
The handler takes its `Connection` from it. It lives in `tandem-inbox-jdbc`, not in core: it is a
convenience of one adapter, and the port to open a transaction waits for the caller that needs it, the
library's own loop.

### 19.2 Why the handler is a closure

The first sketch of the contract was `handle(message, tx)`. Both parameters are gone. The transaction
is ambient (§19.1). The message is the caller's own record, already in its hands when it calls
`apply`, in the type its framework gave it: a `ConsumerRecord`, a Spring `Message`, a deserialized
object. A library type wrapping it would add a conversion and make the core hold the payload, against
the rule that the payload is never logged, traced or kept. The core reads the envelope's attributes
and nothing else:

```java
inbox.apply(event, () -> orders.markPaid(record.key(), payment));
```

The annotation tiers hide even this: the aspect builds the event from the listener's record and the
method body is the handler.

### 19.3 Why a failure marks the transaction rollback only

The mark is advanced before the handler runs: one conditional write that also takes the row lock, so
two consumers racing on a record are serialized before either runs its effect. The alternative, the
effect first and the mark after, needs a locking read up front to get the same serialization: two
statements instead of one.

Mark first has one hazard, and the library does not own the transaction to remove it by rolling back.
Example: the handler fails on A:5 after the mark of A went to 5. If the caller catches the exception
and lets the transaction commit, the mark says 5 was applied and its effect never happened: the
silent loss the library exists to prevent, caused by an ordinary `try` and `catch`. Spring adds a
second way in: by default `@Transactional` commits on a checked exception. Marking the transaction
rollback only closes both: whatever the caller does afterwards, the commit cannot succeed.

### 19.4 Why the store reports and the core decides

Telling a redelivery from a republish from an ordering violation (HLD §3.2) is the same logic on
every store. If each adapter implemented it, each would be a place to get it subtly wrong, and the
contract suite would have to test the classification through every database. So the store does the
one thing only it can do, the atomic conditional write, and reports what it found; the decision is
plain code in core, tested with no database at all.

The second method, `find`, is the only read on the event path, and it runs after a failed attempt
(a handler that threw, or a transaction that did not commit), not per event: the detection of unrecorded skips reads the mark of the failed record before it
reports. That read is what makes the detection exact. Example: A:5 fails on partition 2, and the next
record seen there, at a higher offset, is B:7. If the mark of A is now 5 or more, A:5 was applied by
another instance, and if 5 is among its skipped ids it went through the recorded skip: nothing is reported.
Otherwise the framework passed A:5 over. No signal from the transport is needed on a rebalance, and a record
at a lower offset (an operator's rewind) is not a skip either.

A record held by the `fail` policy on an ordering violation needs a different reading, since its id
is below the mark from the start. Example: A:5 is held with the mark of A at 6, and the next record
seen is B:7. If 5 is now among the last N ids of A, an operator skipped it, since only a recorded
skip puts an id that was never applied in the window. If the mark of A is now below 5, an operator
reset it. Otherwise the framework passed A:5 over, and it is reported.

The operations of increment 3 need more of the store (bulk selectors, the audit table). They get an
interface of their own, so that a store adapter written for the event path is not broken by them.

### 19.5 Why the library watches the end of the transaction

`apply` returns before the caller commits. A counter of applied events raised at that point would
count events whose transaction then failed to commit, and a latency measured there would leave out
the commit, the slowest step. Every transaction mechanism the library joins offers a completion
callback (Spring's synchronization, JTA's, and `JdbcTransactions` itself), so the port asks for it,
and the numbers mean what their names say.

### 19.6 Why the Kafka mapping comes with increment 1

The core is JDK only, so it cannot name a `ConsumerRecord`. A `Delivery` is the neutral view an
envelope reader works on, and something has to build it from a Kafka record: a few lines, needed by
the plain Java consumer of increment 1, by the integration tests, and by the Spring Kafka tier. They
live in `tandem-inbox-kafka`, which therefore starts in increment 1 with that mapping alone and gets
its consumer loop later.

## 20. The low-level design of increment 1

The reasons behind the choices of [LLD-core](LLD-core.md), [LLD-jdbc](LLD-jdbc.md),
[LLD-kafka](LLD-kafka.md) and [LLD-test](LLD-test.md) that the HLD did not already settle.

### 20.1 Why the duplicate costs a second statement

The upsert reports a new event by returning its row, and a duplicate by returning nothing. The core
then needs the row the upsert locked, to classify the duplicate (§2.2). PostgreSQL 18 could return it
from the same statement (`RETURNING old.*`), but the floor is 14, and one form of the statement for
every supported major is worth more than a round trip saved on a duplicate. The read runs under the
lock the upsert took, so it sees the row as it will stay until the transaction ends. A duplicate is
the rare case outside a re-read of the topic, and the guarded form, which the benchmark measures, is
the way to make it cheaper if the numbers ask for it (§8.1).

### 20.2 Why the failure memory keeps the lowest offset

A transaction may carry several records. Say records at offsets 10 and 11 of one partition run in one
transaction, and the handler fails on 11. The inbox first remembers 11, then the transaction rolls
back and the completion of 10 reports that its attempt failed too. The transport will redeliver from
10, the first offset not committed. If the memory kept the latest record, 11, the redelivery of 10
would look like a rewind and the entry would be dropped: a framework that then skipped the batch would
go unreported. Keeping the lowest offset makes the entry the record the transport will offer next,
which is the only one whose fate the next record decides.

### 20.3 Why the in-memory store serializes its transactions

`InMemoryMarkStore` is for unit tests of handlers and of the core, where what matters is what is
written and when it is undone, not how two transactions race. Serializing the transactions with one
lock gives the right answer to every test of that kind with an undo log of a few lines, and avoids a
half faithful imitation of row locks. The races belong to the integration tests against PostgreSQL,
which is where they can actually be proven.

### 20.4 Why the changelog doubles as the Flyway scripts

A Liquibase formatted SQL file is plain SQL whose Liquibase directives are comments, so Flyway runs it
as it is. A second copy under Flyway's naming would be one more file to keep identical, for no gain.
Flyway names also carry a version number, and that number belongs to the application's own migration
history: shipping `V1__...` would collide with the application's own `V1`. The application therefore
copies the file into its migrations under the next number it owns, and the guide says so.

### 20.5 Why the schema is checked on first use

The data model asks the library to fail fast on a schema older than it needs (§12). The plain tier has
no startup phase the library owns: the application builds a `JdbcMarkStore` and calls it. The first
call runs inside the caller's transaction anyway, so checking there costs one read per instance and
needs no `DataSource`, no extra connection and nothing the application must remember to call. The
Spring tier will run the same check at startup, where a context exists to fail.

## 21. Examples

### 21.1 Why the examples live here

An example that uses both libraries could sit in Tandem's repository, in this one, or in a third.
Tandem's repository is frozen during its release candidate, and an example there would depend on a
library still at 0.x: the example would hold back Tandem's releases or lag behind Tandem Inbox's. A
third repository is one more build to keep aligned by hand. Here, the example changes in the same
commit as the API it shows, and its Tandem side moves only when the catalog moves to a new Tandem
release, which is how a real application sees Tandem. The end to end benchmark lives here for the same
reasons, and borrows the examples' story so that a reader recognizes it. If the two projects later
share a repository, the examples are among the parts they share, and move with their names unchanged.

### 21.2 Why two services and an effect that is not idempotent

A single process that writes and reads its own table would hide the point: the consumer side matters
because it is another service, with its own database, that sees only what the broker hands it. Two
databases in one container keep the boundary real at the cost of one line of setup. The effect adds to
a balance, because an idempotent effect (an upsert of the order's status) would absorb a duplicate on
its own and the example would prove nothing. Step 5 shows the same re read without the inbox for the
same reason: a reader sees the wrong balance once, and knows what the library is for.

### 21.3 Why the consumer imports no Tandem class

Tandem Inbox depends on Tandem's message format, not on its classes, and a real consumer usually lives
in another codebase that has no Tandem dependency at all. An example whose consumer reached for
`CloudEventsHeaders` would teach the opposite. Splitting the two services into packages, and checking
the imports in a test, keeps the example honest as it evolves.

### 21.4 Why the story stops at deduplication

Tandem's samples each show one idea and do it in a few minutes; the examples follow them. Poison
events, recovery and observability are tasks with their own chapters, and need operations that come
with increments 3 and 4. The unserialized producer is left to the end to end benchmark, which injects
it on purpose and counts it; in an example it would show a warning in a log, not a lesson.

## 22. The low-level design of increment 2

The reasons behind the choices of [LLD-spring](LLD-spring.md) and of `Redelivery`
([LLD-test §5](LLD-test.md#5-redelivery)) that the HLD did not already settle.

### 22.1 Why a failed attempt rolls back through `beforeCommit`

Spring offers no general way to mark the current transaction rollback only from outside the code that
opened it: `TransactionAspectSupport.currentTransactionStatus()` exists only inside a `@Transactional`
call, and a holder's rollback flag is read by some transaction managers and not by others (JPA reads
its own). A synchronization whose `beforeCommit` throws works under every transaction manager, in a
`@Transactional` method and in a `TransactionTemplate` alike, because every commit runs it. It also
turns the case HLD §4.1 warns about, a caller that catches the inbox's exception and returns, into an
exception from the commit: the record is retried, as with `JdbcTransactions`, instead of acknowledged
with its effect undone. Marking the status alone would have rolled back in silence, and the offset
would have moved on.

The annotation tier does mark the status as well, before rethrowing: there the inbox is inside the
transaction interceptor, and a rollback only status makes the interceptor roll back without calling
`beforeCommit`, so the method's own exception, checked or not, reaches the container unchanged instead
of being replaced by the commit's.

### 22.2 Why the startup check looks at the proxy

The annotation works only if a proxy intercepts the method, and a proxy that is missing fails in the
worst way: the listener runs, the effect is applied, no mark is written, and nothing is reported. A
private or final method, a bean that is not proxied, or an advisor that ends up outside the
transaction are all mistakes of configuration that no test of the handler would see. Checking each
annotated method once, at startup, against the proxy Spring actually built, turns each of them into a
context that does not start, with the method named. The same check holds the claim that one jar works
on Boot 3 and 4: if a line orders its advisors differently, the matrix fails.

### 22.3 Why an advisor and not an aspect

An `@Aspect` needs AspectJ's weaver on the classpath, which Boot 3 brings with `spring-boot-starter-aop`
and Boot 4 under another starter's name. An application that consumes Kafka has no reason to add
either. An advisor with the infrastructure role is picked up by the proxy creator that
`@EnableTransactionManagement` already registers, so the annotation works with what a transactional
application has. Its place inside the transaction advisor follows the order in which the two are
registered, which the startup check of §22.2 verifies rather than assumes.

### 22.4 Why the annotation reads the record through a binder

HLD-spring places `@TransactionalInbox` in the module without a broker, so that the Rabbit integration
can reuse it. The annotation needs two things only the transport knows: where the record is among the
method's arguments, and the default consumer name. A small SPI that each transport implements keeps the
annotation, the interceptor and the startup checks in one place, and lets each transport add its own
refusals (share groups and retry topics for Kafka, a requeue for RabbitMQ).

### 22.5 Why `Redelivery` runs fixed steps

The question an application asks is whether its handler is right, and the steps that answer it are the
same for every handler: a crash before the commit, a rewind, a republish, an event out of order, a
reset. Running them all, in one order, on one store, gives one report that an application asserts with
a single line, and that names the step that broke. The invocations that did not commit are counted
rather than failed: an effect outside the transaction is allowed when it carries an idempotency key
(HLD §4.2), and only the application knows whether it does. A skip by the framework is not the
handler's behaviour, so it stays with the integration tests of each tier.

### 22.6 Why the Spring example runs two contexts in one process

Two databases mean two `DataSource`s, and both Tandem's Spring modules and Tandem Inbox's configure
themselves on a single one, as a real service has. One context per service keeps each autoconfiguration
in its ordinary case, and keeps the example close to two deployments, while one process keeps the single
command and the self check of HLD-examples §4. The crash of step 3 is reproduced by moving the group's
offsets back while the billing context is stopped: it leaves the broker and the database in the state a
crash between the commit and the offset commit leaves, without a hook in the listener that a reader
would mistake for something to copy.

## 23. The low-level design of increment 3

The reasons behind the choices of the operations ([LLD-core §12](LLD-core.md#12-operations-increment-3),
[LLD-jdbc §10](LLD-jdbc.md#10-operations-increment-3), [LLD-spring §8](LLD-spring.md#8-operations-increment-3)).

### 23.1 Why the operations live in core over a store SPI

The operations have a part that does not depend on the store (validating a selector, turning `fromId`
into a mark, logging with operator and reason, counting a skip) and a part that does (the writes and the
record). Putting the first in core keeps it in one place for every store to come, as `apply` does with
the diagnosis, and lets the in memory store run the same operations in a unit test that the JDBC store
runs on PostgreSQL. The contract kit then states the store side once.

### 23.2 Why in the caller's transaction

An operation that opened its own transaction would need a way to open one, which the core does not have
before increment 6, and would differ from `apply` for no gain. In the caller's transaction an operator's
endpoint can also check something of its own before skipping, and commit both together. The
`InboxSkipRecoverer` is the one caller that has no transaction, and it opens one with Spring's
`TransactionOperations`.

### 23.3 Why `fromId` and not the new mark

What an operator knows after a handler bug, or after a regression of the producer's ids, is the first
event to apply again, not a mark. Ids have gaps, so the mark just below it is `fromId - 1` whatever the
gaps are, and asking for `fromId` spares the operator an off by one that would either skip the event or
apply the one before it again.

### 23.4 Why the window may be empty

A reset below every id of the window leaves nothing true to keep there. The other options were a fake id
(the new mark, which was never applied, and which would make an event with that id a republish) or
deleting the row (which would apply again every redelivery below `fromId`). An empty window is honest: an
event below the reset mark at a new offset is reported as an ordering violation, which it is.

### 23.5 Why both stores need one schema version

An application that upgrades the library without the migration could keep consuming on version 1,
since `apply` does not touch the new table. It would then find out during an incident, when an operator
skips a poison event and the operation fails. One version for the whole release makes the startup check
of the Spring tier, and the first use in the plain tier, fail at once.

### 23.6 Why the recoverer runs the dead letter delegate first

The two writes are in two systems, so one of them can fail after the other succeeded. If the skip
committed and the dead letter publish then failed, the error handler would retry the record, the inbox
would see a duplicate, the listener would return normally and the dead letter record would never be
written. In the other order a failed skip only means the record is retried, fails again, and is
published to the dead letter topic a second time: at least once, as the dead letter topic already is.

## 24. The low-level design of increment 4

The reasons behind the choices of [LLD-observability](LLD-observability.md).

### 24.1 Why the MDC is a span recorder

The MDC must be set around the handler, and the handler is run by the core, on every tier: the plain
loop, both Spring tiers, the library's own loop to come. A transport module that set it around its own
call would miss the plain tier on Spring, where the application calls `apply` itself. The core already
needs a scope around the handler for the span; one SPI with a composite lets the transport contribute
the MDC through the same hook, and keeps SLF4J out of the core.

### 24.2 Why no span without a trace context

A consumer span with no parent starts a trace of its own, holding one span and nothing of the business
operation that produced the event. Tandem's relay refuses the same orphan for the same reason. When the
producer propagates its context, as Tandem does, every event has a parent; when it does not, the
application's own Kafka instrumentation is the place to start a trace.

### 24.3 Why the observation, not a second span, on Spring

Spring Kafka opens a span per record when its observation is on. A second span from the inbox, child of
it, would carry the same record twice and make every trace one level deeper. Adding the outcome and the
ids to the observation that exists gives the same information on the span an operator already looks at,
and costs nothing when the observation is off.

### 24.4 Why the stuck gauge is per partition

A partition stops on one record, whatever its source; the alert an operator needs is "this partition has
not moved for N minutes". A source tag would change with each stuck record and leave stale series behind;
the partition and the stream identify what is stuck, and the log of the failed attempts names the record.

### 24.5 Why a lost partition is released, not forgotten

The instance that loses a stuck partition never sees it again, so without a signal its gauge grows until a
restart. Example: A:5 fails on the first instance at 10:00, the partition moves at 10:03, the new owner applies
A:5 at 10:04, and at 10:10 an alert on the maximum across instances fires on a partition that works.

Forgetting the record would fix that and break the opposite case. With an eager assignor a rebalance takes every
partition from every instance and gives most of them back, so the age of a record that still fails would start
again at each one; an event that itself causes rebalances, by holding the thread too long, would never look old
enough to raise the alert. Keeping the record and silencing the gauge until its next failure gives both answers.

An expiry (silent when no attempt came for a while) would need no signal from the transport, but a back off or a
pause longer than the expiry would hide a partition that is stuck.

## 25. The low-level design of increment 5

The reasons behind the choices of [LLD-benchmark](LLD-benchmark.md) and [LLD-release](LLD-release.md).

### 25.1 Why the overhead is measured by draining a topic

The question of the overhead rows is what one record costs with the inbox and without it. Draining a
topic filled beforehand answers it directly: the consumer runs as fast as it can, and the time from the
start of a record's transaction to its commit is the cost. There is no schedule of arrivals, so no
coordinated omission to correct, and the driver does not compete with the consumer for the database.
Latency under a load is another question, answered by a paced run whose latency counts from the
intended send time, so that a stalled consumer cannot hide its stall.

### 25.2 Why the short lived aggregates are simulated

Both tables grow by rule: one mark per aggregate ever seen, and the events of the last seven days in the
processed table. Running for weeks would measure the rule, slowly. What the rule needs from a real
database is the size of a row with its index, after the cleanup; the simulation takes it from
PostgreSQL and lets the clock of the processed table be a column, so eight weeks run in minutes.

### 25.3 Why a reduced port of Tandem's gates

Tandem's gates cover contracts this project does not have yet (an Admin API, an independently
versioned connector, rich source compatibility rules), and took a release candidate cycle to settle.
What protects users of a first release is the binary compatibility of the API, the shipped changesets,
the configuration properties and the names on dashboards. Each of those is a short task; the rest
waits for the contract that needs it.

### 25.4 Why `0.1.0`

A release candidate says that the contracts are the ones meant for 1.0 and only defects are left to find.
That needs users who tried them, and the first release has none: nobody can depend on a library before it is
published. It also needs the open choices on the contracts closed. A 0.x can be used at once and still corrected in a minor, and the stability gates start with
it all the same, so every break is seen and declared. The cost is that the inbox looks younger than the outbox
beside it, which it is.

### 25.5 Why the site section is prepared, not published

Tandem's site is in Tandem's repository, frozen during its release candidate. Preparing the section
here, in the format of that site, makes the later change a copy; a site of its own in the meantime
would split the family's shop window and have to be retired.

## 26. The Admin API and the CLI

The reasons behind [HLD-admin](HLD-admin.md), increment 12.

### 26.1 What Tandem corrected after shipping

Tandem's Admin API and `tandem-cli` went through a release candidate cycle, and each correction it made
is a decision taken here from the start, so that none of them has to be found again:

| Tandem's correction | Here |
|---|---|
| A Jackson databind type in a bean signature stopped the module on every Boot 4 application (Jackson 3), and no test ran on a stock Boot 4 classpath. | The module names Jackson annotations only; a test source set runs on a Boot 4 classpath without Jackson 2 and checks it is absent. |
| An advice without a package scope rendered the host's own errors. | Every advice is scoped to the module's package. |
| An unknown path and a method the path does not define were answered by the host's error page, not a problem. | A resolver scoped to the base path renders them as problems. |
| An unreadable body, and a body not sent as JSON, were answered `500`. | `400 invalid-parameter` for an unreadable body, `415 unsupported-media-type` for another media type. |
| A parsed parameter could answer a `400` its operation did not declare; a failure that was not the request's answered `400`. | Every operation with a parameter or a body declares its `400`, and `400` is only for a value of the request; a failure of the store is `503`. |
| The switch was read as a boolean in one place and as the text `true` in another, so `yes` served the API without the warning. | One reading, `true` exactly, shared by every class that asks. |
| The autoconfiguration ran before the beans it depends on. | Ordered after the inbox's autoconfiguration, by name. |
| The tests that set up MockMvc on their own lost the order of the advices. | One shared MockMvc setup. |
| The CLI escaped `<`, `>`, `&` in JSON payloads; let control characters of server values reach the terminal; ignored the proxy environment; read the developer's environment variables in its tests. | Each one has its test in the CLI from the first commit. |
| `--reason` was required by the CLI but optional in the contract, which could not tighten it without a break. | The reason is required in the contract. |
| The CLI could not be tested against a live Admin API: no runnable distribution existed. | The standalone server ships with the increment, and the CLI's end to end tests run against its image. |
| A problem type was added without its page. | A test fails when a slug of the contract has no page. |
| The README claimed limits the shipped API no longer had. | The READMEs change in the same commit as the API. |

### 26.2 Why the selectors are fields, not path segments

A natural path would be `/consumers/{consumer}/marks/{source}/{stream}/{aggregateId}`. A `ce_source` is a
URI reference (`/orders-service`, `urn:acme:orders`), and Tomcat refuses an encoded slash in a path by
default; an aggregate id may hold any character too. Query parameters on the read and fields of a JSON body
on the writes carry any value, and the four names stay the ones of the Java API.

### 26.3 Why the consumer's stop is acknowledged, not checked

The API runs in another process than the consumer, possibly in none of its instances, and a consumer group
can be inactive for reasons unrelated to an operator. No check from the database can prove that every
instance is stopped. What the API can do is make the precondition explicit, as Tandem's discard asks to
acknowledge the break of the order, and show the evidence it has: the time of the latest write to the
selected marks. A consumer still applying events writes them every few milliseconds; a reset whose dry run
shows a write a second ago is the mistake of [§4.3](#43-reprocessing-after-a-handler-bug) about to happen.

### 26.4 Why the operator is the principal

The audit record is worth what its operator field is worth. A field of the request is whatever the caller
writes in it. The authenticated principal is what the host's security vouches for; when the host
authenticates no one, `unauthenticated` says exactly that, and a reader of the trail sees that the API ran
open.

### 26.5 Why a standalone server

A reset and a delete need every instance of the consumer stopped. An API embedded in the consumer stops with
it, so the embedded API alone cannot serve the runbook it documents, except by keeping the application up
with its listeners stopped, which every application would have to build. A server with the module, a
datasource and no consumer is the general answer; as an image it is also what the CLI's end to end tests
start. It is versioned with the library, since it is the library's module in a box: an image tag is the
library release inside it.

### 26.6 Why the CLI follows `tandem-cli`

An operator of a system built on Tandem uses both CLIs, often in the same incident. The same flags, the same
environment variables with another prefix, the same exit codes for the same failures, the same output modes
and colours make the second one known already. The choices behind `tandem-cli` (Go for a static binary, a
generated client, a generated manual, independent versioning) hold for the same reasons
(`../tandem/docs/LLD-cli.md` §1, §8, §9). A separate binary for now, because Tandem's repository is frozen
during its release candidate; commands of `tandem-cli` later, as a proposal.

### 26.7 Why a summary of the marks, and what it can show

Tandem's operator opens `outbox summary --watch` first: the counts by status say at a glance whether the relay
keeps up. The inbox has no statuses: a mark is a high-water mark, rewritten in place, and its count only grows.
What changes while the consumer works is which marks are written and where the partitions are, so the summary
shows the marks written in the last minute and the highest offset each partition's marks keep. Both answer the
two questions of an incident: is the consumer applying events (before a reset it must not be, after one it
must), and is a partition stuck.

It cannot show Kafka's lag: that needs the topic's end offsets, which only the broker has, and the Admin API
reads the database alone (§26.5). The highest offset kept in the marks is a gauge of progress: a duplicate does
not move a position and a reset clears the positions it lowers.

The read is one pass over the consumer name's marks, measured at about a quarter of a second per million. An
index on `updated_at` would speed up the count of the last minute, but every write of the consumer would pay for
it, on the hot path, for a read an operator makes during an incident. So no index, a documented cost, and a
dashboard that polls every five seconds by default.
