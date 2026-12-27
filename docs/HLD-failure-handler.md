# Tandem: Deciding What Happens to a Failed Event (Design Note)

**Version:** 1.1  
**Status:** Accepted, for 1.1. Not implemented.  
**Companion to:** [HLD.md](HLD.md) §4.6; [HLD-relay-engine.md](HLD-relay-engine.md);
[HLD-admin-api.md](HLD-admin-api.md) §6.1; [LLD-jdbc.md](LLD-jdbc.md) §3.4.2

When a row can no longer be delivered, the application may decide that its aggregate goes on without it. Unless
it says so, nothing changes: the row is `FAILED` and blocks its aggregate.

---

## 1. The problem

A row becomes `FAILED` when its error is permanent or its attempts are exhausted (`tandem.relay.max-attempts`, 10).
From then on the later events of its aggregate wait until an operator replays or discards it (HLD §4.6). The
application learns of it from a log line and a metric, and has no say.

Blocking is the right default: skipping an event breaks the order the library promises. For some events it is the
wrong trade. A note in an activity feed that is too large for the topic should not hold back every later note
until somebody wakes up.

| Need | Today | With this design |
|---|---|---|
| Alert or compensate when an event fails for good | poll the metric or the Admin API | the handler is called with the event and the error |
| Skip an event nobody can deliver | an operator, one event at a time | the handler, or one property |
| Keep strict order | default | default |

---

## 2. Decisions

1. **An optional SPI, `FailureHandler`**, is called before a row becomes `FAILED`. It answers **block** or
   **discard**.
2. **Without a handler, the relay behaves as in 1.0.** Block is also the answer when the handler fails.
3. **A filter: the built-in handler discards only a fault of the message itself**, never one of the broker or the
   configuration (§4).
4. **A guard, always on, limits every discard**, whoever asked for it: too many in a short time, and the relay
   blocks instead (§5).
5. **The guard has hysteresis**: it re-arms only after a longer calm, below a lower threshold (§5.2).
6. **A discarded row can be replayed** while the retention keeps it, when an operator asks for it by name (§6.1).
7. **No schema change.** `DISCARDED` and `discard_reason` exist in every 1.x schema.

---

## 3. The handler

```java
@FunctionalInterface
public interface FailureHandler {
    FailureDecision onFailure(FailedDelivery failure);
}
```

| `FailedDelivery` | |
|---|---|
| `record()` | the row as it was claimed, payload and headers included |
| `error()` | what the dispatcher reported: usually an `OutboxDispatchException`, with the broker's exception as its cause when there is one |
| `attempts()` | attempts made, the last one included, so one more than `record().attempts()` |
| `isPermanent()` | the error is final, as opposed to attempts exhausted |
| `isMessageFault()` | the message itself cannot be delivered (§4) |

| `FailureDecision` | The row | The aggregate |
|---|---|---|
| `block()` | `FAILED`; an operator can replay or discard it | waits |
| `discard(reason)` | `DISCARDED`, with the reason and the last error | goes on with the next event |
| `discardAfter(reason, action)` | as `discard`, once `action` has succeeded (§8) | goes on with the next event |

**The handler always answers what it wants**; the relay applies the guard afterwards. A handler never needs to know
whether discards are suspended.

**Both types can be used in a unit test of the application**: `FailedDelivery` has a builder, so it can gain a
property in a minor version, and `FailureDecision` tells its kind and its reason. A `null` or blank reason and a
`null` action are refused. The action has a type of its own, `DiscardAction`, whose method may throw any
`Exception`, so I/O needs no wrapping.

**Where it lives.** `FailureHandler` is in `tandem-jdbc`, beside `WorkerPool`, which calls it, and `BackoffStrategy`,
which it resembles. It adds no dependency. It is wired with `WorkerPool.builder(...).failureHandler(...)`, or as a
Spring bean.

### 3.1 When it is called

- **Once retries are over**, not at each failed attempt.
- **On the worker's thread, outside any transaction, before the outcome is written.**
- **At least once per row.** A decision is kept until it is written, so a database error calls neither the handler
  nor the guard again. A relay that dies in between does: the row is reclaimed, sent and judged again. Side
  effects must therefore tolerate a repetition.

**It must be quick, and any I/O in it needs a timeout of its own, of a few seconds.** Tandem sets none. While the
handler runs:

- the worker's other aggregates wait, and its cycle age grows: past `stalled-after` (60 s) the relay image reports
  itself down;
- the row's lease runs out. It started before the send, so little of it may be left. Once it expires, another
  worker may take the row, and the decision is no longer written;
- a stop waits for it only about 5 s: 10 s for each worker, of which the sends in flight may take 5.

### 3.2 When it fails

An exception or a `null` answer means `block()`, with an `ERROR` that names the row.

**An `Error` means `block()` too, and is then thrown again**, as the relay already does with one from a dispatcher:
the decision is kept first, then the worker's thread restarts and writes it. The handler is not called again for
that row, so a handler that cannot even load a class does not restart the worker for ever. The same rules hold for
the action of `discardAfter`.

A broken handler can therefore never lose an event.

### 3.3 When it is not called

- **A lease expired on the last attempt.** The reclaim statement makes the row `FAILED`, not a worker (HLD §6.1).
  There is no error to judge: the relay that held the row died, and the event may have been delivered. It stays
  blocked, for an operator.
- **The relay is stopping** (§3.4).

### 3.4 When the relay stops

With a handler configured, a row whose retries are over is treated by how far its judgement got when the stop
begins:

| At the stop | The row |
|---|---|
| Not judged yet, or the handler or the action was interrupted by the stop | back to `PENDING`, without counting the attempt: the next relay sends and judges it |
| Judged `discardAfter`, action not started | back to `PENDING`, the same way |
| Judged, and the action, if any, has succeeded | the decision is written |

The last line keeps an event already copied from being sent and copied again. If the final write fails, the lease
hands the row back, as for any other outcome. If it was on its last attempt, it becomes `FAILED` without a judgement
(§3.3).

A handler that fails for a reason of its own during the stop looks the same as an interrupted one, and its row is
handed back too. An `Error` at that moment ends the thread with nobody to restart it: the lease recovers its rows.

- **The worker must learn of the stop when it begins**, not when its loop ends as today, or an interrupted handler
  would look like a failed one. It clears the interrupt before it writes.
- **Nothing else changes.** A row to retry is written as a retry, and without a handler a row becomes `FAILED` at the
  stop, as in 1.0.

---

## 4. The filter: whose fault it is

"Permanent" does not mean "this message is bad". A missing ACL is permanent too, and it fails **every** event: a
rule that discards permanent errors would empty the outbox. Exhausted attempts say even less, since a long broker
outage exhausts them for healthy events.

`OutboxDispatchException` therefore gains a third case beside "retriable" and "permanent": permanent **because of the
message**. It has its own factory, `OutboxDispatchException.messageFault(...)`, so "retriable and the message's
fault" cannot be written. The existing constructors mean "not the message's fault".

| Failure | Retriable | Message fault |
|---|---|---|
| Kafka: the record is larger than the producer or the topic accepts | no | **yes** |
| RabbitMQ: the client refuses to serialise the message | no | **yes** |
| A value of the row that Tandem's encoder cannot write, such as a `dataschema` that is not a URI | no | **yes** |
| Any other failure while encoding | no | no |
| Kafka's `SerializationException` | no | no |
| Authentication, authorization | no | no |
| Invalid topic, unsupported version, a message no RabbitMQ queue is bound for | no | no |
| Anything else, attempts exhausted | yes | no |

**An encoding failure is not the message's fault by itself.** The router runs inside the encoder, and an
application's own encoder may call a schema registry: a wrong setting or a registry that is down fails there for
every event. The encoder that knows better says so, by throwing `messageFault`. The dispatcher passes that verdict on
as it is; any other exception from an encoder stays permanent and not the message's fault, as today.

Kafka's `SerializationException` cannot come from the row: the relay hands the producer a string and bytes already
encoded.

**A dispatcher that says nothing means "no".** A custom one, or a `tandem-rabbitmq` built before this verdict, never
has an event discarded by the built-in handler. The connector gives the verdict once its floor is 1.1.

**The filter is not proof.** A topic limit lowered by mistake looks like many bad messages. That is what the guard
is for.

### 4.1 The built-in handler

Most applications need no code:

```yaml
tandem:
  relay:
    discard:
      aggregate-types: [ActivityNote]   # default: empty, nothing is discarded
```

It discards the message faults of the listed aggregate types and blocks on everything else. The list is explicit
because giving up order is a property of the events, not of the relay. There is no wildcard. Names match exactly,
case included; a blank one stops the start.

Its reason is a fixed text with the class of the error's cause, or of the error when it has none. The error's
message stays in `last_error` only, because it may quote the payload.

A `FailureHandler` bean of the application decides alone, as a `TopicRouter` bean does; if the property is set as
well, a `WARN` at start says it is ignored. Such a handler is not bound by the filter: it may discard after
exhausted attempts, within the guard.

**The relay image** runs no application code, so it offers the built-in handler only.

---

## 5. The guard

A few bad messages are an exception; a burst is an incident, and in an incident blocking loses nothing. The guard
sits in the relay, after the handler, so it also covers a mistake in the application's own code. The workers of an
instance share one.

### 5.1 Tripping

Up to **10 discards in any 1 minute** go through. The next request trips the guard: that row and the following ones
are blocked instead. They are `FAILED`, so a replay recovers them.

**Tripping stops the discards, not the relay.** Healthy aggregates keep flowing, and health checks do not change: a
restart would only reset the guard.

**A request takes its place in the count before the row is written**, in one atomic step, so concurrent workers
cannot exceed the limit. The place is not given back if the write then finds the lease lost: the guard may trip a
little early, never late. A discard already admitted is written even if the guard trips meanwhile.

**Nor is it given back when the action of `discardAfter` fails.** If the archive is down, the guard trips after 10
failed copies although nothing was discarded. That is wanted: the rows are safe as `FAILED`, and the relay stops
spending a timeout on each of them.

### 5.2 Re-arming, with hysteresis

The guard re-arms by itself after **5 minutes in which no 1-minute span held more than 2 requests**. The five minutes
start at the trip, and start again whenever a span exceeds 2. **Each start forgets the requests before it**:
otherwise a single request just after the trip would still see the burst that caused it, and restart the calm.

- **The long calm matters more than the low threshold.** A blocked aggregate sends nothing more, so the
  requests slow down by themselves while the cause is still there. One quiet minute proves nothing.
- **Only requests to discard count**, admitted or refused. Failures the handler wants blocked, such as those of
  another aggregate type, neither trip the guard nor keep it tripped.
- **The gap between the thresholds prevents flapping**: a rate between 2 and 10 leaves the guard as it is.
- **It re-arms without waiting for a failure**: the relay's maintenance job checks it, so the metric and the log
  are right on a healthy relay too.
- **Nothing is discarded in retrospect.** Rows blocked while it was tripped wait for an operator.

### 5.3 Settings

| Property | Default | |
|---|---|---|
| `tandem.relay.discard.guard-limit` | `10` | discards allowed in one window |
| `tandem.relay.discard.guard-window` | `1m` | the window |

The re-arm values derive from these two: a fifth of the limit, rounded down, for five windows. With a limit from 1
to 4 the fifth is 0, so any request restarts the calm.

The guard cannot be switched off. **A limit of `0` means that nothing is ever discarded**: the guard then has no
state, so it neither trips nor re-arms, logs nothing, and `discard.suspended` stays `0`. A negative limit or a window
that is not positive stops the start. Time is measured on the relay's monotonic clock.

### 5.4 What it does not guarantee

- **It bounds the loss, it does not prevent it.**
- **A slow, steady loss never trips it.** One wrong discard an hour passes forever. The filter prevents that for
  the built-in handler; for a handler of the application, the metric of §6 is the signal.
- **A cause that lasts may trip it again** after each calm, with up to one limit of discards each time.
- **It is per relay instance and in memory.** Three instances allow three times the limit, and every start, of the
  process or of a stopped pool, begins from zero, so a rolling deploy or a crash loop during an incident adds to the
  loss. A count shared in the database would be exact, at the price of a write and a contract for a limit that needs
  no precision.

---

## 6. What an operator sees

| Event | Log | Metric |
|---|---|---|
| A row is discarded | `WARN` with row id, aggregate type and id, attempts | `tandem.outbox.discarded.count`, a counter |
| The guard trips | `ERROR`, once, with instance, limit, window and the row refused | `tandem.outbox.discard.suspended` is `1` |
| The guard re-arms | `INFO`, once | back to `0` |
| A row is blocked | `ERROR`, as today | `tandem.outbox.failed.count`, as today |

The log and the counter follow the write: a discard not written because the lease was lost is not reported. The
reason is never logged, since an application writes it.

**The alerts change.** An alert on `failed.count` alone does not see a discarded event. An application that turns
discards on adds two: `discarded.count` increasing, and the highest `discard.suspended` of the instances at `1`.

**Who discarded it.** `discard_reason` starts with `relay: ` when the relay wrote it. It is a convention, not proof:
an operator may type the same. The relay always adds it, whatever the handler's reason starts with. The Admin API
already returns the field; only its description changes, since it now says "operator-supplied". The reason reaches
the API, so it must not carry personal data or payload. An operator's discard is not counted, and the guard does not
limit it.

**Listing them.** `status=DISCARDED` has no index of its own, so on a large outbox the Admin API reads through the
delivered rows to find them. The guide says so and points to the log, which names each row. An index can follow if
this proves slow in use.

### 6.1 Replaying a discarded row

In 1.0 a discard is final, because a person asked for it and acknowledged the consequence. An automatic one can be a
mistake: a topic limit lowered for five minutes discards good events, and their rows are still there, whole, until
the retention deletes them (14 days by default).

**A `DISCARDED` row therefore becomes replayable**, under the rules of a `DONE` one: it is skipped while a later row
of its aggregate is in flight, and it reaches the consumer after later events. The risk is the one a replay of a
`DONE` row already has.

**Only by name**: the replay of that single message, or a bulk replay that lists `DISCARDED` among its statuses. A
bulk replay without statuses still takes `DONE` and `FAILED` only, so no script starts resending discarded events.
`ReplayService` follows one rule for Java callers too: without statuses it never takes a `DISCARDED` row, even when
the id range holds a single row. The Admin API's replay of one message lists the three statuses itself.

**It holds for a row an operator discarded, too.** The relay cannot tell them apart with certainty, and naming the
message is a deliberate act.

**The replay clears `discard_reason`**, so the field keeps its meaning: it is set on a `DISCARDED` row only.
`last_error` survives, `replays` counts the replay, and the `WARN` of the discard remains in the log.

A replayed row, discarded or `FAILED`, is judged like any other: if the cause is still there, it may be discarded
again. The guide says to fix the cause first.

---

## 7. What it means for consumers

- **An event is missing.** The later events of the aggregate arrive without it, and nothing on the wire says so.
  The guide states it where it documents the property, and advises against listing a type when:
  - its events are deltas: a consumer that adds them up would be wrong from then on. An event that carries the
    whole state heals with the next one;
  - its consumers expect `seq` without gaps: they would see one that never closes.
- **A discarded event may have been delivered.** After exhausted attempts, an acknowledgement may have been lost.
  "Discarded" means that delivery was never confirmed. A message fault does not have this doubt.

---

## 8. A dead letter

Tandem ships none. A handler can copy the event elsewhere before it is discarded:

```java
return FailureDecision.discardAfter("Too large, kept in the archive", () -> archive.store(failure.record()));
```

The relay runs the action **only once the guard has admitted the discard**, on the worker's thread. If it throws,
the row is blocked, and it is not run again when only the write of the decision is repeated. So an event refused by
the guard is not copied, and one that could not be copied is not discarded.

**The copy can still be made twice, or beside a row that stays in the outbox**: the relay may die after it, or the
lease may expire during it. The copy should be idempotent on the row id, with a short timeout (§3.1).

The guide advises against a dead letter topic on the same Kafka cluster for the events that are too large: it has
usually the same limit, and a slow broker would hold the worker for `max.block.ms`. A table is the simpler place.

---

## 9. Rejected alternatives

- **Discarding every permanent error.** One missing ACL would discard all the traffic (§4).
- **Taking every encoding failure for the message's fault.** It includes the router and the application's encoder
  (§4).
- **The guard without the filter.** It loses the events before the trip, and misses a slow loss (§5.4).
- **One threshold.** The requests slow down as aggregates block, so the guard would re-arm in the middle of the
  incident (§5.2).
- **Telling the handler whether discards are suspended.** A handler that then chooses to block would look like calm
  to the guard; counting every failure instead would let one aggregate type keep the guard tripped for another.
  `discardAfter` covers the need without either.
- **Counting a discard only after its write.** Concurrent workers could pass the limit together.
- **Re-arming by hand only.** After a burst of minutes, the discards would stay off until somebody noticed.
- **Stopping the relay when the guard trips.** It would hold back healthy aggregates, which HLD §4.6 rules out.
- **A third answer, "retry again".** `max-attempts` and `BackoffStrategy` already decide it.
- **Calling the handler in the transaction that writes the outcome.** Its slowness would hold a connection and a
  row lock, and most side effects are not in that database anyway.

**Out of scope: the last event wins.** For events that carry the whole state, a failed one could be skipped only
when a newer event of the aggregate exists. It would be safer than a plain discard, but it needs a query on the
aggregate and a rule of its own. It can come later as another built-in handler.

---

## 10. Decisions confirmed

1. The guard's defaults: 10 in 1 minute, re-armed after 5 minutes with no more than 2 in any minute. They are
   judgement, not measurement. As defaults that decide behaviour, they are frozen until 2.0 once released
   (HLD-api-stability §2).
2. The built-in handler takes a list of aggregate types, without a wildcard.
3. The guard cannot be switched off, only given a higher limit.
4. The `relay: ` prefix in `discard_reason`, instead of a new column. A column can still be added later.
5. A `DISCARDED` row can be replayed, by name only (§6.1).

---

## 11. What changes

| Where | Change |
|---|---|
| `tandem-core` | `OutboxDispatchException.messageFault`; `OutboxStore` gains the discard of a claimed row, and its return to `PENDING` without counting the attempt, both fenced to its lease, the first returning whether the row was written; default methods on `TandemMetrics`; the javadoc of `OutboxRecord.discardReason()`, which now says that the relay never sets it |
| `tandem-jdbc` | `FailureHandler`, `FailedDelivery`, `FailureDecision`, `DiscardAction`, the guard and its check in the maintenance job, the call in `RelayWorker`, which learns of a stop as it begins; the `WorkerPool` builder, the settings in `RelayConfig`; `JdbcReplayService` for §6.1 |
| `tandem-cloudevents`, `tandem-kafka` | the verdict of §4; `KafkaRelay` passes on a `messageFault` from the encoder instead of wrapping it |
| `tandem-micrometer` | the two meters of §6 |
| `tandem-spring-relay` | the properties of §4.1 and §5.3 and their reference file, the handler bean |
| `tandem-admin` | the replay of a `DISCARDED` message, and the text of the refusal |
| `tandem-cli` | the generated client follows the contract; the help names `DISCARDED` and no longer calls a discard irreversible |
| `tandem-benchmark` | its store wrapper forwards the new operations |
| `tandem-test` | `InMemoryOutbox` implements the new store operations and the replay, `RecordingMetrics` the new metrics |
| `docs/admin-api.openapi.yaml` | first of all: both replays accept `DISCARDED`, with the descriptions that name the replayable statuses; the description of `discardReason` |
| `site/problems/message-not-replayable/` | `DISCARDED` among the replayable statuses, in the same change as the contract |
| Reference files | the effective defaults of `tandem-jdbc` and `tandem-spring-relay`, the meters of `tandem-micrometer` |
| Documents | HLD §4.6, §5.3 and §8; HLD-relay-engine; HLD-admin-api; HLD-monitoring; HLD-api-stability §4.1, where `FailureHandler` and `DiscardAction` are SPI; LLD-core, LLD-jdbc, LLD-kafka, LLD-spring-config; the guide (reliability, configuration, observability, troubleshooting, the relay image, the Admin API, the CLI, personal data) |

The schema and the published messages stay as they are. Relays of 1.0 and 1.1 can run together: a 1.0 one blocks
where a 1.1 one may discard. `tandem-rabbitmq` follows with a release of its own, once its floor is
1.1: it gives the verdict of §4 and passes on a `messageFault` from the encoder, as `KafkaRelay` does.

**Tests.**

- Without a handler, a failed row blocks its aggregate, as in 1.0.
- Each row of the table of §4, with the built-in handler, for a listed type and for one that is not; a router that
  throws is not a message fault.
- After a discard, the next event of the aggregate is published; other aggregates are not affected.
- A handler that throws, or answers `null`, blocks. One that throws an `Error` blocks too, is not called again for
  the row, and the worker goes on after its restart.
- The three lines of §3.4, one by one, and a stop without a handler, as in 1.0.
- A database error while the decision is written neither repeats the handler or its action, nor counts twice in the
  guard. A lost lease is not reported as a discard.
- An action that throws blocks the row and keeps its place in the guard; an action is not run when the guard
  refuses.
- An encoder's `messageFault` reaches the handler through `KafkaRelay`.
- The guard, on a controlled clock: the limit is reached and passed; a rate between the thresholds changes nothing;
  a broken calm starts again; one request right after the trip does not restart it; it re-arms with no further
  failure; blocked failures of another type do not delay it; concurrent workers never exceed the limit; a limit of
  `0` neither trips nor logs.
- A replay by name delivers a discarded row and clears its reason, and skips it while a later row of the aggregate
  is in flight; a replay without statuses leaves it, for one id as for many.
- `FailedDelivery.toString()` prints no payload, no header value and no error text.
