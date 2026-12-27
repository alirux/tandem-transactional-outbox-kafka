# Tandem: Deciding What Happens to a Failed Event (LLD)

**Version:** 0.6  
**Status:** Built, for 1.1.  
**Implements:** [HLD-failure-handler.md](HLD-failure-handler.md) 1.1  
**Modules touched:** `tandem-core`, `tandem-jdbc`, `tandem-cloudevents`, `tandem-kafka`, `tandem-micrometer`,
`tandem-spring-relay`, `tandem-admin`, `tandem-test`, `tandem-cli`, `tandem-benchmark`. **No new module, no new
dependency, no schema change.**  
**Companion to:** [LLD-core.md](LLD-core.md) §2.2, §2.5, §3; [LLD-jdbc.md](LLD-jdbc.md) §3.4.2;
[LLD-kafka.md](LLD-kafka.md) §4; [LLD-spring-config.md](LLD-spring-config.md) §2.2, §4.4;
[HLD-admin-api.md](HLD-admin-api.md) §6.2

The HLD settles what happens to an event that cannot be delivered. This document settles where each piece lives,
its signatures, its SQL and its tests. "HLD §n" below means HLD-failure-handler; the main design is cited as HLD.md.

---

## 0. Placement at a glance

| Piece | Module | Package | Visibility |
|---|---|---|---|
| `OutboxDispatchException.messageFault`, `isMessageFault` | `tandem-core` | `com.codingful.tandem.core.exception` | public |
| `OutboxStore.markDiscarded`, `release` | `tandem-core` | `com.codingful.tandem.core.port` | public |
| `TandemMetrics.incrementDiscarded`, `recordDiscardSuspended` | `tandem-core` | `com.codingful.tandem.core.port` | public |
| `FailureHandler`, `DiscardAction` | `tandem-jdbc` | `com.codingful.tandem.jdbc` | public, SPI |
| `FailedDelivery`, `FailureDecision` | `tandem-jdbc` | `com.codingful.tandem.jdbc` | public, final |
| `DiscardMessageFaults` (the built-in handler) | `tandem-jdbc` | `com.codingful.tandem.jdbc` | package-private |
| `DiscardGuard` | `tandem-jdbc` | `com.codingful.tandem.jdbc` | package-private |
| `WorkerPool.Builder.failureHandler` | `tandem-jdbc` | `com.codingful.tandem.jdbc` | public |
| `RelayConfig.discardGuardLimit`, `discardGuardWindow` | `tandem-jdbc` | `com.codingful.tandem.jdbc` | public |
| `TandemRelayProperties.Discard` | `tandem-spring-relay` | `com.codingful.tandem.spring.relay` | package-private |

Every addition is additive. Each new public type and member carries `@since 1.1`.

---

## 1. Core

### 1.1 `OutboxDispatchException`

```java
private final boolean messageFault;

/** Permanent because of the message itself: sent again unchanged, to a healthy broker, it fails again. */
public static OutboxDispatchException messageFault(String message, Throwable cause)
public static OutboxDispatchException messageFault(String message)

public boolean isMessageFault()
```

| State | Written with | `isRetriable()` | `isMessageFault()` |
|---|---|---|---|
| retriable | `new OutboxDispatchException(message, true[, cause])` | `true` | `false` |
| permanent | `new OutboxDispatchException(message, false[, cause])` | `false` | `false` |
| message fault | `messageFault(message[, cause])` | `false` | `true` |

The two public constructors keep their signature and set `messageFault` to `false`. The factories use a private
constructor, so no caller, subclasses included, can write "retriable and the message's fault". A `null` cause is
allowed, as in the constructor. The `serialVersionUID` stays: an added field is a compatible change.

### 1.2 `OutboxStore`

```java
/**
 * One delivery attempt failed for good and the event is given up: DISCARDED, which does not block the aggregate.
 * Counts the attempt. Fenced to the attempt exactly like markForRetry.
 * @return whether the row was written; false when the attempt no longer holds it
 */
boolean markDiscarded(OutboxRecord claimed, String reason, String error);

/**
 * Hands claimed rows back to PENDING, with their attempts, last error and due time as they were. Each row is
 * fenced to its attempt.
 * @return the rows released; fewer than given when an attempt no longer holds its row
 */
int release(Collection<OutboxRecord> claimed);
```

**Both are abstract.** `OutboxStore` is a provided interface, which may gain abstract methods in a minor
(HLD-api-stability §4.1), and a default could only throw or pretend.

`release` is today's package-private `JdbcOutboxStore.releaseUnsent`, moved to the port under a shorter name with its
SQL unchanged. Being public now, it refuses `null` and returns 0 for an empty collection without opening a
connection, as `markDoneBatch` does. `RelayWorker.releaseUnsent()` loses its cast, and the callers in `RunClaimIT`
follow the name. The rules that send rows back unsent (`maySend`, `stopped`, `releaseAfterFatal`) stay limited to a
`JdbcOutboxStore`: only their comments, which say that no other store can take a row back, are corrected.

### 1.3 `TandemMetrics`

An SPI, so both are `default` with an empty body:

```java
/** The relay discarded an event: one call per row written. An operator's discard is not counted. */
default void incrementDiscarded() { }

/** @param suspended whether this instance's guard is refusing discards */
default void recordDiscardSuspended(boolean suspended) { }
```

### 1.4 Javadoc that becomes wrong

| Where | Says today | Will say |
|---|---|---|
| `OutboxRecord.discardReason()`, and the comment on its field | supplied by an operator, never by the relay | "Why this row was discarded, by an operator or by the relay, whose reasons start with `relay: `; `null` unless the row is `DISCARDED`" |
| `OutboxStatus` | `DISCARDED` is reachable only via the Admin API on a `FAILED` row | reached from `FAILED` by an operator, or from `IN_FLIGHT` by the relay; a replay by name brings it back |
| `DiscardService` | "permanently abandoning delivery" | the row is skipped; it can still be replayed by name |
| `ReplayService`, `ReplayCriteria` | nothing on the default | without statuses a replay takes `DONE` and `FAILED` only; `DISCARDED` must be listed |
| `MessageEncoder`, `KafkaMessageEncoder`, on `encode` | any exception is permanent | the same, plus: throw `OutboxDispatchException.messageFault` when a value of the row is the reason |

---

## 2. The API in `tandem-jdbc`

### 2.1 `FailureHandler` and `DiscardAction`

```java
@FunctionalInterface
public interface FailureHandler {

    /** Never null: a null answer blocks. */
    FailureDecision onFailure(FailedDelivery failure);

    /** The built-in handler (§2.4). */
    static FailureHandler discardMessageFaults(Collection<String> aggregateTypes) {
        return new DiscardMessageFaults(aggregateTypes);
    }
}

@FunctionalInterface
public interface DiscardAction {
    void run() throws Exception;
}
```

Both close their javadoc with the `<b>SPI:</b>` paragraph of `BackoffStrategy`, and join the SPI row of the table in
HLD-api-stability §4.1. The javadoc of `FailureHandler` states the thread, "at least once", the need for a timeout of
a few seconds and thread safety: one instance serves every worker of the pool.

### 2.2 `FailedDelivery`

```java
public final class FailedDelivery {
    public OutboxRecord record();
    public Throwable error();
    public int attempts();            // record().attempts() + 1
    public boolean isPermanent();     // error() is an OutboxDispatchException that is not retriable
    public boolean isMessageFault();  // error() is an OutboxDispatchException with that verdict

    public static Builder builder();  // record(OutboxRecord), error(Throwable), build()
}
```

The builder takes the two values that cannot be derived, and `build()` refuses either one missing with a
`NullPointerException`. The other three are computed, so a test cannot build a contradictory failure. `error()` is
the dispatcher's own exception, already taken out of the `CompletionException` a future adds.

`toString()` is `FailedDelivery{record=<OutboxRecord.toString()>, attempts=…, permanent=…, messageFault=…,
errorType=<class name>}`: never the error's message.

### 2.3 `FailureDecision`

```java
public final class FailureDecision {
    public static FailureDecision block();
    public static FailureDecision discard(String reason);
    public static FailureDecision discardAfter(String reason, DiscardAction action);

    public boolean isDiscard();
    public Optional<String> reason();          // empty for block()
    public Optional<DiscardAction> action();   // present for discardAfter only
}
```

- A `null` reason or action throws `NullPointerException`; a blank reason throws `IllegalArgumentException`.
- No public enum for the kind: two answers need none, and an enum would join the list of HLD-api-stability §4.2.
- `toString()` is `FailureDecision{discard=…, action=…}`, two booleans: the reason is written by the application and
  may quote its data.

### 2.4 The built-in handler: `DiscardMessageFaults`

It answers `discard` when `failure.isMessageFault()` and the row's aggregate type is in its set, `block()`
otherwise. The set is an immutable copy; a `null` or blank name throws `IllegalArgumentException`; an empty set
blocks everything.

The reason is `"The message itself cannot be delivered: " + type`. `type` is the class name of the error's cause, or
of the error when it has none: with Kafka
`org.apache.kafka.common.errors.RecordTooLargeException`, which says more than `OutboxDispatchException`.

### 2.5 Construction and settings

`WorkerPool.Builder.failureHandler(FailureHandler)` refuses `null`; not called, there is no handler. The
three-argument constructor of `WorkerPool` does not change.

| `RelayConfig.Builder` | Default | Refused with `IllegalArgumentException` |
|---|---|---|
| `discardGuardLimit(int)` | `10` | negative |
| `discardGuardWindow(Duration)` | 1 minute | zero or negative |

`WorkerPool`'s starting line gains `, failureHandler:<none or class name>, discardGuardLimit:…,
discardGuardWindowMs:…`.

---

## 3. The guard: `DiscardGuard`

```java
final class DiscardGuard {
    DiscardGuard(String instanceId, int limit, Duration window, LongSupplier nanoTime)
    boolean admit(OutboxRecord record);   // takes a place, or refuses
    void rearmIfCalm();                   // called by the maintenance job
    boolean suspended();                  // for the gauge
    int rearmLimit();                     // limit / 5
    Duration calm();                      // 5 windows
}
```

**State**, under the instance's monitor: `ArrayDeque<Long> requests` (instants of `nanoTime`), `boolean tripped`,
`long calmSince`.

```
admit(record):
    if limit == 0: return false                       # no state, no log, action not run
    synchronized:
        now = nanoTime()                              # read inside, so the instants are in order
        rearmed = rearm(now)
        drop from the head every request with now - t >= window
        if not tripped and requests.size() < limit:
            requests.add(now); verdict = ADMITTED
        else if not tripped:
            tripped = true; calmSince = now; requests.clear(); verdict = TRIPPED
        else:
            requests.add(now); verdict = REFUSED
            if requests.size() > rearmLimit: calmSince = now; requests.clear()
    log the re-arm and the trip, outside the monitor
    return verdict == ADMITTED

rearm(now):                                           # under the monitor
    if not tripped or now - calmSince < calm: return false
    tripped = false; requests.clear()
    return true

rearmIfCalm():
    if limit == 0: return
    synchronized: rearmed = rearm(nanoTime())
    if rearmed: log
```

- **What `requests` holds.** Armed, the discards admitted in the last window. Tripped, the requests refused in the
  last window and since `calmSince`. It is cleared at each change of state, because the two counts differ.
- **A start of the calm forgets the request that caused it too.** One request right after the trip is therefore the
  first of its span, and does not restart the calm unless the re-arm limit is 0.
- **Atomicity.** The count and the place are one step under the monitor, so concurrent workers never exceed the
  limit. No place is given back.
- **Re-arming does not depend on the job alone.** `admit` checks first, so a request after the calm is judged by an
  armed guard even with a long `reclaimInterval`.
- **Memory.** At most `limit` instants while armed and `rearmLimit + 1` while tripped, allocated as they come. A very
  high limit costs memory only if that many discards really happen in one window.
- **Time.** The pool passes `System::nanoTime`, a test its own `LongSupplier`. Instants are compared by difference.
  `TimeUnit.NANOSECONDS.convert(Duration)` turns the window into nanoseconds and saturates. The calm is five times that
  number, and `Long.MAX_VALUE` when the product would overflow: never `Duration.multipliedBy`, which throws.
  `calm()` returns `Duration.ofNanos` of that same number. The milliseconds in the log lines saturate the same way, in
  the starting line of the pool too, since `Duration.toMillis` throws on a window that long.
- **Limits from 1 to 4** give a re-arm limit of 0: any request restarts the calm.
- `synchronized` is enough, `suspended()` included: only the workers, the jobs thread and the metrics thread call it,
  all platform threads, and nothing inside does I/O.

**One guard per start.** `WorkerPool.startThreadsAndJobs` creates it from `cfg.instanceId()` and the two settings,
and gives it to every worker it creates. A worker of an earlier run that outlived its `stop()` keeps the old one, so
it cannot take places in the new.

**The jobs.** With a handler, the `scheduler` thread runs `rearmIfCalm()` every `reclaimInterval`, as a tick of its
own beside `reclaimTick`, so a failed reclaim does not skip it. `metricsTick` calls
`rearmIfCalm()` too, then `metrics.recordDiscardSuspended(guard.suspended())`, in its first block, the one that needs
no database: the gauge follows a trip and a re-arm within `metricsInterval`, however long `reclaimInterval` is. The
log of a trip is immediate.

---

## 4. `RelayWorker`

### 4.1 State and wiring

```java
/** Set by the pool before the thread starts, like onSettled. Not called: a failed row blocks, as in 1.0. */
void failureHandler(FailureHandler handler, DiscardGuard guard, BooleanSupplier stopBegun)

/** What to write for the failure at the head of the queue, kept until written. Null: not judged yet. */
private Outcome judged;

/** Either BLOCK, or a discard with its reason. */
private record Outcome(String discardReason) { static final Outcome BLOCK = new Outcome(null); }
```

**`judged` needs no `volatile`.** Only the worker's thread touches it, and a restart hands it over safely: the dying
thread itself runs the uncaught-exception handler that starts the new one, and `Thread.start` gives the
happens-before edge. `unwrittenDone` and `unreleased` already rely on it. `failures` is a FIFO that only this thread
polls, so its head is the failure `judged` belongs to.

### 4.2 The flow

`flushFailures()` keeps its shape; `judged = null` joins `failures.poll()`.

```
handleFailure(record, error):
    cause = unwrap(error); attempts = record.attempts() + 1
    if retriable(cause) and attempts < maxAttempts:
        as today                                              # markForRetry
        return
    if handler == null:
        as today                                              # ERROR, markFailed
        return
    if judged == null:
        if stopBegun: handBack(record, null); return
        judged = judge(record, cause)                         # null: handed back
        if judged == null: return
    withInterruptCleared:
        if judged is BLOCK:
            log ERROR "failed permanently", as today; store.markFailed(record, cause.getMessage())
        else if store.markDiscarded(record, "relay: " + judged.discardReason, cause.getMessage()):
            log WARN; if metrics.isEnabled(): metrics.incrementDiscarded()
        else:
            log DEBUG                                         # the attempt no longer holds the row

judge(record, cause):
    try:
        decision = handler.onFailure(FailedDelivery of record and cause)
    catch Exception e: return failed("Failure handler failed", e)
    catch Error fatal: judged = BLOCK; log ERROR; throw fatal
    if decision == null: return failed("Failure handler answered null", none)
    if not decision.isDiscard(): return BLOCK
    if decision has an action and stopBegun: handBack(record, null); return null
    if not guard.admit(record): return BLOCK
    if decision has an action:
        try: action.run()
        catch Exception e: return failed("Discard action failed", e)
        catch Error fatal: judged = BLOCK; log ERROR; throw fatal
    return Outcome(decision.reason)

failed(message, e):
    if stopBegun: handBack(record, e); return null            # taken as interrupted by the stop
    log ERROR; return BLOCK

handBack(record, e):
    log DEBUG; unsent.add(record)
```

- **A failed write repeats only the write.** The exception leaves `flushFailures()` before `poll()`, `judged` stays
  set, and the next call goes straight to it: neither the handler, nor the action, nor the guard is called again.
- **An `Error` is stored before it is thrown.** It passes the `catch (Exception …)` clauses of `runWorker` and ends
  the thread; the restarted one finds `judged` and writes `FAILED`.
- **Order.** The rows of the run behind the failed one are in `unsent`, and `releaseUnsent()` runs only after the
  failures' loop. If the discard cannot be written they are not released, so nothing overtakes a row still
  undecided. The rows put off (`writeAndWakePutOff`) come last, as today.
- **A row handed back** joins `unsent`, so one statement returns it together with the rest of its run, and a failed
  release is retried by the existing `unreleased` list.
- **A metrics adapter that throws** after the write leaves the failure queued, as after a retry today. The write is
  repeated, the fence drops it, and only the `DEBUG` line follows: its text is true in this case too.
- **The lease may be lost before the judgement.** The handler is called all the same, since the worker does not
  know; the fence then drops the outcome (HLD §3.1).

---

## 5. Stopping

**How the worker learns of it.** The pool passes `() -> !isCurrent(workerRun)`. `beginHalt()` sets the volatile
`running` to `false` before it interrupts the threads, so a handler that wakes up from the interrupt already finds
the stop begun. The worker's own `stopping` flag is not reused: it also ends the runs (`maySend`, `onOutcome`), and
setting it earlier would change the stop of a relay without a handler.

| At the stop (HLD §3.4) | In the code |
|---|---|
| Not judged yet | `judged == null` and `stopBegun`: handed back, the handler is not called |
| Handler or action interrupted | it throws, or the handler answers `null`, with `stopBegun` true: handed back |
| `discardAfter`, action not started | checked before the guard, so no place is taken: handed back |
| Judged, and the action, if any, succeeded | `judged` is set: written, by the loop or by the final flush |

- **A failure of its own during the stop looks the same as an interrupted one.** The row is handed back, and the
  next relay judges it.
- **A handler that swallows the interrupt and answers** has judged, so its answer is written.
- **The interrupt is cleared around the writes and restored after them** (`withInterruptCleared`, the pattern of
  `stopSending`), since a connection pool may refuse an interrupted thread. With a handler this also wraps the
  `releaseUnsent()` of `flushFailures()`. Restoring it matters: without the flag, the wait after a failed cycle could
  last up to `reclaimInterval`, inside the join.
- **The retry of a row, and `markFailed` without a handler, are not wrapped**: they write as today, and if one fails the
  lease recovers the row with nothing lost. A judgement is different, since its action may have run already.
- **An `Error` during the stop** ends the thread, which is not restarted: its last outcomes are left to the lease,
  as for an `Error` of a dispatcher today.
- **A row that cannot be handed back** goes to the lease too, and the reclaim counts an attempt. On the last one it
  becomes `FAILED` without a judgement (HLD §3.3).

**The time budget.** `stop()` waits up to 10 s for each worker, and the settling of the sends in flight
(`SETTLE_ON_STOP`) takes up to 5 s of them. A handler or an action that ignores the interrupt has therefore about 5 s
left. Past the join `stop()` goes on and releases the buckets while the daemon thread still runs: its late write is
fenced to the lease, or fails if the pool of connections is already closed. Nothing is lost, but the action may be
repeated. This is why the documented timeout is a few seconds.

`kill()` shares `beginHalt()` and behaves the same.

---

## 6. SQL

In `JdbcOutboxStore`, through `Jdbc.runCommitted` like the other outcomes:

```sql
-- markDiscarded: skipped by the head-of-chain claim, so the aggregate goes on
UPDATE tandem_outbox
   SET status = 4, attempts = attempts + 1, last_error = ?, discard_reason = ?,
       locked_by = NULL, locked_until = NULL
 WHERE id = ? AND locked_until = ?
```

It returns `executeUpdate() == 1`. The fence is the one of `markFailed` (LLD-jdbc §3.4.2).

**A NUL character in the error or the reason is replaced with U+FFFD before the write**, in `markDiscarded`,
`markForRetry`, `markFailed` and `JdbcDiscardService.discard` alike, by one helper in `Jdbc` that leaves `null` as it
is. PostgreSQL text cannot hold one, so the write would fail at every attempt and hold back the worker's later
failures. An error can carry one when an encoder of the application quotes a payload, and an operator's reason can
carry one through the Admin API, which answers 500 today. For the three existing writes this is a fix of its own
(§13, commit 4), also for `1.0.x`.

`release` keeps `RELEASE_UNSENT_SQL`: one statement for all the rows, each fenced to its lease, which leaves
`attempts`, `last_error` and `next_attempt_at` as they were.

The comment on `discard_reason` in the shipped schema files says "operator-supplied" and stays: a shipped changeset
is byte-identical for ever (LLD-api-stability §5.1). LLD-jdbc §1.2 carries the current meaning.

---

## 7. Replaying a discarded row

### 7.1 The two implementations

`JdbcReplayService` and `InMemoryOutbox` change in the same way:

- `REPLAYABLE` becomes `DONE, FAILED, DISCARDED`, and still filters the statuses requested;
- a new `REPLAYED_BY_DEFAULT` = `DONE, FAILED` is what no statuses means, whatever the other selectors;
- the reset also clears the reason: `discard_reason = NULL` in `resetToPending`, `discardReason(null)` in memory.

The in-flight successor rule applies to the three statuses alike. A `DONE` or `FAILED` row has no reason, so clearing
it changes nothing for them.

`InMemoryOutbox` also implements `markDiscarded` and `release` with the fence of `mutateAttempt`, which now reports
whether it held. `RecordingMetrics` gains `discarded()` (a count) and `discardSuspended()`.

### 7.2 The Admin API

`OutboxAdminService.replayMessage` adds `.statuses(Set.of(DONE, FAILED, DISCARDED))`. `replayBulk` does not change:
its parser already accepts every status name, and today a `DISCARDED` one matches nothing. The text of
`MessageNotReplayableException` becomes "must be DONE, FAILED or DISCARDED, with no later message of its aggregate
IN_FLIGHT".

### 7.3 The contract, edited first

`docs/admin-api.openapi.yaml` changes in its descriptions only:

| Place | New text |
|---|---|
| `POST /outbox/messages/{id}/replay`, description | Resets a DONE, FAILED or DISCARDED message to PENDING so the relay re-publishes it. |
| the same, `409` | …it must be DONE, FAILED or DISCARDED, with no later message of its aggregate IN_FLIGHT |
| `POST /outbox/messages/{id}/discard`, description | "permanently discarded" becomes "discarded", and at the end: A discarded message can still be replayed, by naming it, until the retention deletes it. |
| `POST /outbox/replay`, description | Replays the DONE and FAILED messages matching the criteria, and the DISCARDED ones only when `statuses` lists them. The rest is unchanged. |
| `OutboxEntry.discardReason` | Why this message was discarded; null for one that is not DISCARDED. Written by the operator who discarded it, or by the relay, whose reasons start with "relay: ". A replay clears it. |
| `ReplayRequest.statuses` | Which statuses to replay: DONE, FAILED and DISCARDED are eligible, any other matches nothing. When omitted alongside another selector, DONE and FAILED rows matching that selector are replayed, never DISCARDED ones. |

**oasdiff** has nothing to report: no path, schema, enum or default changes, and documentation edits keep their
compatible level (LLD-api-stability §6.2). No entry goes in `gradle/accepted-breaks.txt`.

**The generated client follows in the same commit.** `apps/tandem-cli/internal/client/generated.go` carries these
descriptions as comments, and CI fails on any difference: run `make generate` in `apps/tandem-cli`.

**The problem pages** under `site/problems/`:

- `message-not-replayable/index.html` names the three statuses in its three sentences and in its example, and says
  that a bulk replay takes a `DISCARDED` message only when it is listed;
- `index.html` names them in the row of that problem;
- `ordering-break-not-acknowledged/index.html` no longer says that a discard abandons the event permanently;
- `message-not-discardable/index.html` says that a message already `DISCARDED` may have been discarded by an operator or
  by the relay, and that its `discardReason` tells which.

### 7.4 `tandem-cli`

The commands work as they are. Their texts in `apps/tandem-cli/internal/cmd/outbox.go` do not, and change:

- `replay`: "reset DONE, FAILED or DISCARDED to PENDING";
- `replay-bulk`: "Replay the DONE and FAILED messages matching criteria", and `--status` "eligible status (DONE,
  FAILED or DISCARDED), repeatable; default DONE and FAILED";
- `discard`: no longer "irreversible", in its description and in its question (§12).

The help of the two replays adds that `DISCARDED` needs an Admin API of 1.1: an older one answers 409 to a single
replay, and a bulk one matches nothing.

`make docs` regenerates `apps/tandem-cli/docs/cli/`, which CI also checks.

---

## 8. The verdicts of the transports

**`CloudEventFactory.dataSchemaOf`** throws `OutboxDispatchException.messageFault("The row's dataschema header is not
a URI (permanent)", cause)` for a stored value that `URI.create` refuses. The message does not quote the value; the
cause does, in the log only, as today. The configured default is a `URI` already, so it never gets there. No other
value of a row is known to make the CloudEvents encoder fail; any other failure stays permanent and not at fault.

**`DefaultErrorClassifier`**: a `RecordTooLargeException` gives `messageFault`, with the text of today. Every other
class keeps its verdict.

**`KafkaRelay.dispatch`**, where encoding fails:

```java
ack.completeExceptionally(encodingVerdict(encodeFailure));

/** The encoder's own word that the message is at fault; anything else is permanent, whoever's fault it is. */
private static OutboxDispatchException encodingVerdict(RuntimeException encodeFailure) {
    return encodeFailure instanceof OutboxDispatchException verdict && verdict.isMessageFault()
            ? verdict : permanent(encodeFailure);
}
```

A retriable `OutboxDispatchException` thrown by an encoder is still wrapped as permanent. The router runs inside the
encoder, so its exceptions take the second branch, unless it throws `messageFault` itself.

**`tandem-rabbitmq`** changes when its `tandemFloor` is 1.1: the same `encodingVerdict` in `RabbitRelay.dispatch`, and
`messageFault` in `failureOfPublish` for the client's `IllegalArgumentException`. A returned message stays permanent
and not at fault. Until then it wraps every encoding failure, so its rows are never discarded by the built-in
handler, whichever core it runs with.

---

## 9. Spring

### 9.1 Properties

`TandemRelayProperties` gains a last component, `@DefaultValue Discard discard`:

```java
/**
 * @param aggregateTypes aggregate types whose events are discarded when the message itself cannot be delivered,
 *                       names as written, case included; default none
 * @param guardLimit     discards allowed in one window; default {@code 10}, {@code 0} never discards
 * @param guardWindow    the window; default {@code 1m}
 */
record Discard(@DefaultValue List<String> aggregateTypes, Integer guardLimit, Duration guardWindow) {
    Discard {
        aggregateTypes = aggregateTypes == null ? List.of() : List.copyOf(aggregateTypes);
    }
}
```

The two `@DefaultValue` give an empty list and a `Discard` when Spring binds none of the keys, or only the guard's. The
compact constructor makes the list immutable, and empty when it is missing. A key set to `null` in YAML, as a profile
may do to clear the list, reaches the binder as an empty string on every supported Boot line and binds to an empty list,
as `[]` does; the test reads real YAML, since that is up to the loader. A test that builds `TandemRelayProperties` by
hand passes a `Discard`.

A `discard:` section left with no key under it, or set to `null`, stops the start on Boot 3, whose binder cannot turn an
empty string into a nested record, and is ignored on Boot 4. Over a file of lower priority that does set the keys, it
changes nothing on either line: only the key clears the list, and the guide says so. That is Spring's rule for every nested section, so Tandem adds nothing; the
reference file comments the section out with its keys.

`buildRelayConfig` copies the two guard settings when set, like every other one. The generated metadata lists
`tandem.relay.discard.aggregate-types`, `…guard-limit` and `…guard-window`; `checkSpringMetadata` accepts new keys.
`tandem-relay-reference.yml` documents the three after `max-attempts`, commented out, marked "since 1.1".

### 9.2 Wiring

The choice is made in `tandemWorkerPool`, where the pool is built, through an `ObjectProvider<FailureHandler>`
parameter:

```java
private static Optional<FailureHandler> failureHandler(ObjectProvider<FailureHandler> application,
        List<String> types) {
    FailureHandler own = application.getIfAvailable();
    if (own == null) {
        return types.isEmpty() ? Optional.empty() : Optional.of(FailureHandler.discardMessageFaults(types));
    }
    if (!types.isEmpty()) {
        LOG.warn("The application's FailureHandler decides alone, `tandem.relay.discard.aggregate-types` is ignored"
                + " handler:{}, aggregateTypes:{}", own.getClass().getName(), types);
    }
    return Optional.of(own);
}
```

- **Tandem contributes no `FailureHandler` bean.** Behind `@ConditionalOnMissingBean` its method would not run when
  the application has one, and the `WARN` would never be written.
- **Without either, no handler is set**, and the relay behaves as in 1.0, stop included.
- **Two beans and no `@Primary`** stop the start with Spring's own error, which names them.
- A blank name stops the start, through §2.4. An application with a `WorkerPool` bean of its own wires the handler
  itself, like every other collaborator.
- `TandemRelayAutoConfiguration` gets an SLF4J logger, as `IgnoredDestinationRouter` has.

The relay image needs no code: the keys reach it when its pin moves to 1.1.

---

## 10. Meters and log lines

`MicrometerTandemMetrics` registers `tandem.outbox.discarded.count`, a counter, and
`tandem.outbox.discard.suspended`, a gauge of 0 or 1, in its constructor like the others.

| Logger | Level | Line | Throwable |
|---|---|---|---|
| `RelayWorker` | `WARNING` | `Outbox row discarded, its aggregate goes on without it rowId:…, aggregateType:…, aggregateId:…, attempts:…` | the delivery error |
| `RelayWorker` | `ERROR` | `Failure handler failed; the row is blocked rowId:…, aggregateType:…, aggregateId:…, attempts:…` | the handler's |
| `RelayWorker` | `ERROR` | `Failure handler answered null; the row is blocked rowId:…, aggregateType:…, aggregateId:…, attempts:…` | none |
| `RelayWorker` | `ERROR` | `Discard action failed; the row is blocked rowId:…, aggregateType:…, aggregateId:…, attempts:…` | the action's |
| `RelayWorker` | `DEBUG` | `Failed row handed back unjudged, the relay is stopping rowId:…, aggregateType:…, aggregateId:…` | when there is one |
| `RelayWorker` | `DEBUG` | `Discard not written, this attempt no longer holds the row rowId:…, aggregateType:…, aggregateId:…` | none |
| `DiscardGuard` | `ERROR` | `Too many discards; failed rows are blocked instead instanceId:…, limit:…, windowMs:…, rowId:…, aggregateType:…, aggregateId:…` | none |
| `DiscardGuard` | `INFO` | `Discards allowed again after a calm period instanceId:…, limit:…, windowMs:…` | none |

The existing `Outbox row dispatch failed permanently` is written for every blocked row, before its write as today,
whether the handler, a failure or the guard decided it. The decision's reason appears in no line.

---

## 11. Tests

No mocks; `InMemoryOutbox`, `RecordingDispatcher` and `RecordingMetrics` as collaborators, a real PostgreSQL in the
`IT` classes. `RecordingDispatcher` can only fail with a plain verdict, so it gains
`failRecord(long id, OutboxDispatchException failure)`.

| Class | Scenarios |
|---|---|
| `VirtualThreadFootprintTest`, `MicrometerReferenceTest` | the guard is listed among the relay's own classes that may hold a monitor; the port's methods are called with a `boolean` too |
| `RecordingDispatcherTest` | a record fails with exactly the exception given |
| `ExceptionHierarchyTest` | `GIVEN_a_fault_of_the_message_WHEN_reported_THEN_it_is_permanent`; `GIVEN_a_permanent_failure_WHEN_reported_without_saying_whose_fault_THEN_it_is_not_the_message` |
| `FailedDeliveryTest` (new) | attempts and verdicts derived from the row and the error; `GIVEN_sensitive_payload_headers_and_error_WHEN_printed_THEN_none_of_them_appears` |
| `FailureDecisionTest` (new) | each answer tells its kind and reason; a missing or blank reason and a missing action are refused; `GIVEN_a_sensitive_reason_WHEN_printed_THEN_it_does_not_appear` |
| `DiscardMessageFaultsTest` (new) | listed and unlisted type; other permanent failure; exhausted attempts; a name in another case; a blank name; `GIVEN_an_error_quoting_the_payload_WHEN_discarded_THEN_the_reason_names_only_its_type` |
| `DiscardGuardTest` (new) | see below |
| `RelayWorkerFailureHandlerTest` (new) | see below |
| `WorkerPoolTest` | an `Error` in the handler: the row blocks, is judged once, the worker goes on; a restarted pool begins with an armed guard; the guard re-arms with no further failure; an interrupted handler hands its row back; a stop without a handler blocks the failed row as in 1.0 |
| `RelayConfigTest`, `RelayDefaultsReferenceTest` | refused values; the two settings, plus `DiscardGuard.rearmLimit` and `DiscardGuard.calm`, since they decide behaviour too |
| `JdbcOutboxStoreIT` | `GIVEN_an_error_that_quotes_a_NUL_WHEN_the_failure_is_recorded_THEN_it_is_stored_without_it`, for each outcome, with an error without a message stored as `NULL`; the discard writes reason, error and attempt and frees the next row; `GIVEN_a_row_claimed_again_WHEN_the_old_attempt_discards_it_THEN_nothing_changes`; a release leaves attempts, error and due time |
| `JdbcDiscardServiceIT` | an operator's reason that holds a NUL is stored without it |
| `RelayWorkerStaleOutcomeIT` | `GIVEN_an_expired_lease_WHEN_the_discard_is_written_THEN_it_is_not_reported` |
| `RunClaimIT` | a run whose middle row is given up goes on in order; one whose middle row the stop leaves unjudged goes back whole, that row included |
| `JdbcReplayServiceIT`, `InMemoryOutboxReplayAndDiscardTest` | a discarded row named by status is replayed, its reason cleared, its error kept, its replay counted; skipped behind a later row in flight; left alone without statuses, for a single id as for an aggregate. The comments of the existing tests that call `DISCARDED` terminal or never replayed are corrected |
| `InMemoryOutboxTest` | the two store operations and their fence |
| `CloudEventFactoryTest`, `DefaultErrorClassifierTest` | the verdicts of §8 |
| `KafkaRelayTest` | an encoder's message fault arrives as it is; its retriable failure and a failing router stay permanent and not at fault |
| `EndToEndIT` | `GIVEN_an_event_too_large_for_the_topic_WHEN_its_type_may_be_discarded_THEN_the_next_event_of_the_aggregate_is_delivered`, on a real broker, with a pool built by the test since `TandemTestContainer.newRelay` takes no handler |
| `OutboxAdminServiceTest`, `OutboxAdminControllerTest`, `OutboxAdminIT` | the replay of one discarded message; a bulk replay with and without the status |
| `MicrometerTandemMetricsTest` | the counter; the gauge up and back to 0 |
| `TandemRelayConfigMappingTest` | the guard settings, set and unset |
| `DiscardSettingsTest` (new, on every Boot line) | the autoconfigured pool on an in-memory outbox, configured with real YAML: no handler by default; the property alone, for a listed and an unlisted type; a bean alone; both, with the `WARN`; two beans and a blank name stop the start; a list cleared with `null` or `[]` discards nothing |

**`DiscardGuardTest`**, on a controlled time:

- `GIVEN_as_many_discards_as_the_limit_WHEN_another_is_requested_THEN_it_is_refused_and_reported_once`;
- `GIVEN_old_discards_WHEN_the_window_slides_past_them_THEN_new_ones_are_admitted`;
- `GIVEN_a_suspended_guard_WHEN_the_requests_stay_between_the_two_limits_THEN_it_stays_suspended`;
- `GIVEN_a_suspended_guard_WHEN_one_request_follows_at_once_THEN_the_calm_is_not_restarted`;
- `GIVEN_a_calm_almost_over_WHEN_a_burst_arrives_THEN_the_calm_begins_again`;
- `GIVEN_a_calm_period_WHEN_no_request_arrives_THEN_discards_are_allowed_again`;
- `GIVEN_a_limit_below_five_WHEN_a_single_request_arrives_THEN_the_calm_begins_again`;
- `GIVEN_the_longest_possible_window_WHEN_the_guard_is_suspended_THEN_it_stays_suspended`;
- `GIVEN_a_limit_of_zero_WHEN_discards_are_requested_THEN_all_are_refused_in_silence`;
- `GIVEN_many_workers_at_once_WHEN_they_request_discards_THEN_the_limit_is_never_exceeded`.

**`RelayWorkerFailureHandlerTest`**, whose stop is an `AtomicBoolean` of the test:

- the next event of the aggregate is published after a discard, and other aggregates are not affected;
- the handler is asked once retries are over, never at a retried attempt;
- a handler that throws or answers `null` blocks the row; so does an action that throws, which keeps its place;
- an action refused by the guard is not run, and a request to block takes no place;
- `GIVEN_a_database_error_WHEN_the_decision_is_written_again_THEN_the_handler_and_its_action_are_not_repeated`, with
  a delegating store that fails once, checking the guard's count too;
- one test for each line of the table in §5, and one for an outcome written with the interrupt cleared and restored;
- the stored reason starts with `relay: `.

**`DiscardStormIT`** (new, `tandem-jdbc`): a running pool of several workers on a real PostgreSQL, a limit of 5 and a
window of 1 s, so a calm of 5 s. The dispatcher fails chosen rows as the message's fault. One scenario, from the storm
to the recovery, `GIVEN_a_storm_of_undeliverable_events_WHEN_it_passes_THEN_the_relay_discards_again`:

1. twenty aggregates have an undeliverable event followed by a good one, written before the pool starts so that the
   storm fits in one window: exactly 5 rows end `DISCARDED` and 15 `FAILED`,
   the good events of the 5 are delivered, those of the 15 wait, and the guard reports itself suspended;
2. an undeliverable event during the suspension ends `FAILED`;
3. after the calm, with no failure in between, the guard reports itself armed and the next undeliverable event is
   discarded;
4. the 15 blocked aggregates are still blocked: re-arming does not judge them again.

The fakes that implement `OutboxStore` gain the two methods: in `RelayWorkerTest`, `RelayWorkerCycleTest`,
`RelayWorkerOrderViolationTest`, `WorkerPoolTest`, `OutboxStoreDefaultTest`, `OutboxAdminServiceTest`,
`OutboxAdminConfigurationTest` and `TandemAdminEndToEndTest`, and `FaultInjectingOutboxStore` of `tandem-benchmark`.

**Reference files** (`./gradlew test -PupdateReferenceFiles`), lines added and none changed:

| File | Lines |
|---|---|
| `libs/tandem-jdbc/src/test/resources/reference/defaults.txt` | `DiscardGuard.calm=5m`, `DiscardGuard.rearmLimit=2`, `RelayConfig.discardGuardLimit=10`, `RelayConfig.discardGuardWindow=1m` |
| `libs/tandem-micrometer/src/test/resources/reference/meters.txt` | `tandem.outbox.discard.suspended gauge - []`, `tandem.outbox.discarded.count counter - []` |
| `libs/tandem-spring-relay/src/test/resources/reference/effective-defaults.txt` | `tandem.relay.discard.aggregate-types=[]`, `tandem.relay.discard.guard-limit=10`, `tandem.relay.discard.guard-window=1m` |

`EffectiveDefaultsReferenceTest` derives a `RelayConfig` accessor from each key's name, which a nested key does not
have: it gets a case for each of the three.

---

## 12. `outbox discard` still asks for a confirmation

A discard is no longer irreversible, but the later events of the aggregate go out at once and a replay cannot restore
their order. That is the reason `tandem-cli` now gives, in its question and in LLD-cli §5. `--yes` stays: it is also
the acknowledgement the API requires.

---

## 13. Commits, in order

Each is green on its own, `./gradlew check` included, and carries its tests and its documents.

| # | Commit | Documents in the same commit |
|---|---|---|
| 1 | `feat(admin): replay a discarded message when it is named`: the contract first, then the generated client, the problem pages, §7.1 and §7.2 | HLD.md §5.3 and §8; HLD-admin-api §6.1 and §6.2; LLD-core §1.2; LLD-jdbc §1.2; `guide/admin-api.md` §1.5 and §3.3 |
| 2 | `docs(cli): say that a discarded message can be replayed`: §7.4 | LLD-cli §5; `guide/cli.md` §1.5 and §2.3 |
| 3 | `feat(kafka): tell a fault of the message from other permanent failures`: §1.1 and §8 | LLD-core §3; LLD-kafka §4 |
| 4 | `fix(jdbc): store an error or a discard reason that holds a NUL character`: §6 | LLD-jdbc §3.4.2 |
| 5 | `feat(core): let a store discard a claimed row or take it back`: §1.2 and §6, with every implementer | LLD-core §2.2; LLD-jdbc §3.4.2; LLD-test §1 |
| 6 | `feat(jdbc): let the application decide what happens to a failed event`: §1.3, §2 to §5, `RecordingMetrics` | HLD.md §4.6 and §5.3; HLD-relay-engine §3; HLD-api-stability §4.1; LLD-core §2.5; LLD-jdbc §3.1, §3.4.2, §4 and §6; LLD-test §2 and §3 |
| 7 | `feat(micrometer): report discarded events and a suspended guard` | HLD-monitoring §1 and §3; LLD-micrometer §2 |
| 8 | `feat(spring-relay): discard undeliverable events of the listed types`: §9 | LLD-spring-config §2.2, §4.2 and §4.4 |
| 9 | `docs(guide): explain when a failed event can be discarded` | `reliability.md` §1, §2.2, §2.7 (new) and §5.2, `configuration.md` §3.2, `observability.md` §2.4, §3.2 and §3.3, `troubleshooting.md` §3, §4 and §6.3, `known-limitations.md` §1.1, `consuming-events.md` §2 and §5, `adoption.md` §9, `rabbitmq.md` §7, `advanced-integration.md` §6 and §7, `relay-image.md` §5, `personal-data.md`, all marked **Since 1.1**; `README.md`, where it says that a permanently failed event stops its aggregate, with the same mark; the statuses of the HLD and of this document |

The replay comes first because it is useful alone, and a relay that discards should not ship before its undo. The
problem page may go live before 1.1: the site's problem pages are the exception to the rule on unreleased content
(HLD-release-lines §6).

**Where the three properties are listed:** the metadata an IDE reads, generated; `tandem-relay-reference.yml`;
`effective-defaults.txt`; `guide/configuration.md` §3.2, with the builder method of each; LLD-spring-config §2.2. The
first three move in commit 8, the guide in commit 9.

**Examples.** The guide carries two, for `advanced-integration.md`: a `FailureHandler` bean, and a dead letter through
`discardAfter`. The README of `tandem-sample-spring` replays the row it has just discarded, in commit 1. No sample
application configures a handler: they show the common case, which is the default.

**Benchmark.** Only `FaultInjectingOutboxStore` changes, in commit 5. No new scenario: the handler and the guard run on
the failure path alone, so a delivery that succeeds costs what it does today. S6 goes on proving the default, a poison
event that blocks its aggregate.

**Dashboard and alerts.** In `tools/tandem-benchmark/src/main/resources/grafana/`, `tandem-dashboard.json` gains a panel
with the discards and the suspended guard, and `tandem-alert-rules.yml` the two alerts of HLD §6: a warning when
`tandem.outbox.discarded.count` increases, and one when `tandem.outbox.discard.suspended` is 1 on any instance. Both
files change in commit 7. Without a handler neither alert can fire.

**The rest of the site waits for 1.1.** `site/outbox/index.html` and `site/how-it-works/index.html` say that a poison
event blocks its aggregate, which stays true by default. A mention of the handler goes in a pull request of its own,
merged once 1.1 is on Maven Central (HLD-release-lines §6).
