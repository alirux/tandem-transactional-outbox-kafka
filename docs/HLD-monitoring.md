# Tandem: Monitoring (Design Note)

**Status:** Implemented. Every metric listed here is emitted by the relay.
**Companion to:** [HLD.md](HLD.md) §7

This note is the detail behind HLD §7: the metric catalogue behind the `TandemMetrics` port, what
`order_violation.count` can and cannot tell an operator, the alerting guidance, how to tell the
causes of a growing backlog apart, and how to detect an absent relay. HLD §7 keeps the port, the
key signals and the rule that matters most; everything else lives here. Metric names are a
contract.

---

## 1. The port and the metric catalogue

Metrics are emitted through a **`TandemMetrics` port** (`tandem-core`, **no-op by default**) so
that core and `tandem-jdbc` never depend on a metrics library. The optional **`tandem-micrometer`**
adapter binds the port to a Micrometer `MeterRegistry`; it is wired only where the relay runs, so
the client write-side never inherits Micrometer (HLD §1.3). The measurements below are the port's:

| Metric | Type | Description | Priority |
|---|---|---|---|
| `tandem.outbox.lag.count` | Gauge | Number of rows with `status=PENDING` | High |
| `tandem.outbox.lag.age_seconds` | Gauge | Age of the oldest PENDING row in seconds | **Critical** |
| `tandem.outbox.published` | Counter | Rows transitioned to `status=DONE`, cumulative — a throughput *rate* is a query the TSDB derives (e.g. Prometheus `rate()`), not something Tandem computes, hence no `.rate` suffix on a plain counter | High |
| `tandem.outbox.publish.latency` | Timer (histogram) | Time from a row's `created_at` to its broker ack, one sample per successfully published row — the runtime-verifiable approximation of the HLD §10 NFR "relay latency" KPI (`COMMIT` → ack, p50 < 200 ms / p99 < 1 s at normal load). Approximation, not exact: `created_at` is set at `INSERT`, not `COMMIT` (a caller transaction that does more work after the outbox insert makes this an upper bound, never an underestimate), and the two ends are read from different clocks — the database's and the relay's — so a persistent skew between them shows up as a constant offset, not noise. Published as a **percentile histogram**, not a client-computed percentile: percentiles cannot be averaged across relay instances, but a TSDB (e.g. Prometheus `histogram_quantile()`) derives a correct multi-instance p95/p99 from the published buckets | **Critical** |
| `tandem.outbox.failed.count` | Gauge | Rows with `status=FAILED` **right now** — a live count, read the same way as `lag.count`, not a tally of failure events (a row can leave `FAILED` via an operator's `DISCARDED` transition, and this must reflect that) | High |
| `tandem.outbox.blocked.count` | Gauge | PENDING rows sitting behind a `FAILED` row of the same aggregate — waiting, but unclaimable until an operator resolves the head. Counted by `lag.count` as well, deliberately: they are undelivered events, and a backlog gauge that hid them would read healthy while an aggregate is entirely stalled. Reported separately because the two situations demand opposite responses — see the alerting rules below | High |
| `tandem.outbox.order_violation.count` | Counter | Cumulative events published **behind** one already published for the same aggregate — the symptom of a violated write-side ordering precondition (HLD §4.2, [HLD-seq.md](HLD-seq.md) §6 and §6.2). Each row is judged on the ordering it declares: the number the application supplied, or the row's `id` where it supplied none. Operator replays are excluded at the source (the relay checks the row's `replays`), so a non-zero value always means writers to one aggregate are not serialised, never that someone ran a recovery action. **It under-reports heavily: a zero reading is not evidence the precondition held** — see the note below the table before relying on it. Opt out with `orderViolationDetection = false` | **Critical** |
| `tandem.outbox.retry.count` | Counter | Cumulative retry attempts | Medium |
| `tandem.outbox.lease_expired.count` | Counter | Rows reclaimed from expired leases (proxy for worker crashes) | Medium |
| `tandem.outbox.workers.active` | Gauge | Number of active relay workers (thread alive; does **not** imply making progress — pair with `workers.cycle_age_seconds`) | Medium |
| `tandem.outbox.workers.cycle_age_seconds` | Gauge | Seconds since the least-recently-progressed live worker last completed a claim cycle, 0 when no worker is alive (LLD-jdbc §3.8). Read in-process from the worker pool itself, never the database, so it keeps reporting while the database is unreachable — the direct signal for "running but not making progress": `workers.active` alone cannot distinguish a working worker from one merely alive but stuck (e.g. blocked in a database call that never returns) | High |
| `tandem.outbox.bucket.uncovered` | Gauge | Buckets with PENDING rows but no live owner (coverage stall); derived from `tandem_bucket_lease`, so reported under the **`LEASE`** coordination mode (HLD §3.2) — standalone, or embedded-with-`LEASE`. Under `SINGLE` there is no lease table; supervised worker-thread restart (LLD-jdbc §3.1) keeps coverage and `lag.age_seconds` is the backstop | High |
| `tandem.outbox.destination.stopped` | Gauge | Destinations (with Kafka, partitions) that do not answer and for which this instance holds rows back (LLD-jdbc §3.6). Read in-process, like `workers.cycle_age_seconds`. Always 0 with a dispatcher that cannot tell a stopped destination. Each instance reports those it met, so across instances take the maximum, not the sum | High |
| `tandem.outbox.discarded.count` | Counter | Events the relay discarded because the application's `FailureHandler`, or `tandem.relay.discard.aggregate-types`, gave them up (since 1.1, [HLD-failure-handler.md](HLD-failure-handler.md) §6). One per row written; an operator's discard is not counted. A discarded row never enters `failed.count`, so no other metric shows it. Always 0 without a handler | High |
| `tandem.outbox.discard.suspended` | Gauge | `1` while this instance's guard refuses discards, having admitted too many in a short time, and blocks the rows instead; `0` otherwise (since 1.1, [HLD-failure-handler.md](HLD-failure-handler.md) §5). Read in-process. Each instance has a guard of its own, so across instances take the maximum | High |
| `tandem.relay.config.invalid` | Gauge | Set to 1 (tagged `check`) when a startup config invariant is violated — e.g. `rowLease ≤ delivery.timeout.ms`; the relay then fail-fasts (LLD-jdbc §3.5). Registered like any other gauge, with one accepted gap: it is set once, immediately before the process aborts, so a pull-based scraper (Prometheus) can race the process exit and never read it. The relay's own `ERROR` log line at the same call site is the durable channel for this specific case; the metric still helps a continuous-poll backend or a sidecar that reads the registry directly | High |

## 2. What `order_violation.count` can and cannot tell an operator

> It is detected in-process at
> publish time because it is undetectable afterwards: a violation leaves the rows in the table in
> perfect order, so no query over `tandem_outbox` can find it later. That
> also bounds what the counter sees, in five ways — the first of which is the most common and is not
> a matter of lost state:
> 1. **Both commits inside one poll cycle → invisible by construction.** If the next claim finds both
>    rows already committed, the head-of-chain gate publishes them in ascending `id` order regardless
>    of which committed first, so nothing ever reaches a claim result to flag. The identical write-side
>    race is *visible* only when a claim happens to run inside the window between the two commits —
>    narrower than one `pollInterval` (default 100 ms). Faster transactions are therefore *more* likely
>    to hide the defect, not less. [HLD-seq.md](HLD-seq.md) §3.3 works the example.
> 2. **A relay restart** loses every watermark, since they live only in memory.
> 3. **LRU eviction** past the 4096 most-recently-published aggregates of a worker loses that
>    aggregate's watermark.
> 4. **A `LEASE` rebalance** moving buckets to another instance — a scale-up, a deploy, a peer
>    crashing — leaves the aggregates in those buckets tracked by nobody until they publish again.
>    Unlike the two above this one leaves a trace: bucket release and acquisition are logged at
>    `INFO`, so an investigation can date the gap.
> 5. **`SINGLE` coordination with more than one relay instance** splits an aggregate's history across
>    peers, since every instance polls every bucket. Nothing marks the division and no instance can
>    detect the situation, which makes this the one cause with no signal at all. It is already a
>    misconfiguration for other reasons ([HLD-relay-engine.md](HLD-relay-engine.md) §1); degraded detection is the one that hides the others.
>
> A worker thread dying and being restarted does **not** lose its watermarks, nor does anything move
> an aggregate between workers of one instance — the bucket-to-worker split is fixed at pool
> construction. [HLD-seq.md](HLD-seq.md) §6 has the full table.
>
> So the counter **under-reports and never over-reports**: a non-zero reading is always a real
> violation, worth an incident; a zero reading proves nothing. **There is no runtime signal that
> confirms the precondition holds** — that has to be established statically, by checking that
> concurrent writers to one aggregate actually serialise: that the domain write is flushed *before* the
> outbox insert (HLD §4.2, [HLD-seq.md](HLD-seq.md) §3.3), and that concurrent writers contend on a shared row at all rather than only on
> children of the aggregate. Do not treat a long-running zero as verification.

## 3. Alerting guidance

- `lag.age_seconds` > threshold (e.g. 60s) **and `blocked.count` == 0** → relay is stalled or
  under-provisioned. **The second half of that condition is not optional.** A `FAILED` row blocks its
  aggregate's chain permanently, and every row behind it stays `PENDING`, so a *single* terminal
  failure pins `lag.count` above zero for good and makes `lag.age_seconds` climb linearly, for ever,
  while the relay delivers every other aggregate perfectly. Without the `blocked.count` qualifier this
  rule latches on after the first poison message and never clears again — it stops being a signal.
  Measured, not theorised: after one poisoned aggregate a demo run finished with 12 744 rows `DONE`,
  1 `FAILED`, and 109 `PENDING` — all 109 behind that one failure, with the age gauge past three
  minutes and still rising at one second per second.
- `blocked.count` > 0 → **not** a relay problem: an aggregate is stalled behind a failure and needs a
  replay or a `DISCARDED` decision. Pair it with `failed.count`, which says how many heads are stuck;
  `blocked.count` says how much traffic is queued behind them, which is what decides the urgency.
- **`lag.*` stale or absent → alert on that too.** The lag gauges are read *by the relay*, on a
  periodic reading (`metricsInterval`, default 10s). A relay that is down therefore does not report
  a growing backlog — it reports **nothing**, and the gauges freeze at their last value or disappear
  entirely, while the backlog keeps growing unseen. The one failure this signal cannot cover on its
  own is the one where the whole relay is gone, so an operator must also alert on the *absence* of a
  fresh reading (a staleness / `absent()` rule), not only on a high value. Under `LEASE` a surviving
  peer keeps reporting and `bucket.uncovered` covers the partial case; with a single relay there is
  no such witness. A lag reading computed **outside** the relay — the Admin API (HLD §7.2), which queries
  the same table — is the natural complement, and the reason not to treat these gauges as sufficient.
- **A burst shorter than `metricsInterval` is invisible by design.** The reading is periodic, not
  event-driven, so a backlog that builds and drains between two readings never appears. The gauges
  are a trend and alerting signal, not a diagnostic trace; lower the interval where finer resolution
  is worth the cost. That cost is not flat: `count(*)` uses the partial index on `status = 0`, but
  `min(created_at)` is not indexed, so the query is proportional to the backlog — most expensive
  exactly when the backlog is large.
- **`order_violation.count` > 0 → a write-side bug, and the alert never clears on its own.** Unlike every
  other signal here this one does not describe the relay's health at all: the relay behaved correctly and
  is telling you that two writers to one aggregate ran concurrently, which HLD §4.2 forbids. Nothing in Tandem
  can repair it and no amount of waiting helps — the events for that aggregate have already been consumed
  out of order. Alert on any increase, and note that the counter is cumulative for the life of the process,
  so the actionable rule is on `increase(...)` over a window rather than on the absolute value. The
  identifiers needed to find the aggregate are in the `ERROR` the relay logs alongside it; the metric
  alone says only that it happened. **This rule catches violations, it does not rule them out** — per
  the note above the counter under-reports by construction, so a quiet alert is not a green light on
  the write side.
- **`published` not growing while `lag.count` exceeds `blocked.count` → nothing is delivered at all.** Apart from
  the age rule on purpose. During a partial outage the oldest row belongs to a destination that does not answer, so
  the age climbs from the first minute and reads the same whether the other destinations are healthy or have stopped
  too. This rule also survives a `FAILED` row, which silences the age rule.
- `publish.latency` (95th percentile) > threshold (e.g. 30 s) → events go out late. It sees only what is published:
  during a partial outage it describes the destinations still served, which is what is wanted, and with no sample it
  says nothing, which is why the rule above goes with it.
- `destination.stopped` > 0 → some destinations do not answer; the relay's `WARN` names each. Alone it is a contained
  outage. With the latency climbing, the backlog has begun to hold back the healthy ones too (LLD-jdbc §3.6).
- `failed.count` > 0 → manual intervention required
- `discarded.count` increasing → the relay gave events up and their aggregates went on without them. Only for an
  application that turns discards on: `failed.count` does not see these rows. Alert on `increase(...)` over a window,
  since the counter is cumulative. A slow, steady increase never suspends the guard, so no other alert sees it. The
  relay's `WARN` names each row, which can be replayed by name until the retention deletes it
- `discard.suspended` = 1 on any instance → too many events could not be delivered in a short time, which looks like an
  incident and not like a few bad messages. The relay blocks them instead: they are `FAILED` and nothing more is lost.
  Find the common cause, such as a topic's size limit that was lowered, then replay the rows. The gauge returns to 0 by
  itself after a calm period, and the rows blocked meanwhile stay blocked
- `lease_expired.count` growing rapidly → workers are crashing; investigate JVM health
- `workers.cycle_age_seconds` > threshold (e.g. 60s) → a worker is alive but not progressing (stuck
  claim/dispatch iteration); this reads directly in-process, never the database, so unlike every other
  gauge here it keeps reporting even while `tandem_outbox` itself is unreachable — useful signal on
  its own for exactly the failure mode the others are blind to. **Not a sign of delivery:** a worker whose every claim
  finds only rows of a stopped destination completes its cycles, and this gauge stays near zero while nothing goes out

## 4. Telling the five "the backlog is growing" cases apart

A rising backlog has five very different
causes, and the metrics separate them only when read together — the value alone is not enough:

| | `lag.age_seconds` | `published` | `workers.active` | `workers.cycle_age_seconds` | `blocked.count` |
|---|---|---|---|---|---|
| **Relay absent** — not started yet, disabled, or dead | series **absent or frozen** | absent | absent | absent | absent |
| **Relay stalled** — running but not making progress | present, **climbing** | ≈ 0 | > 0 | **climbing** | 0 |
| **Relay under-provisioned** — working flat out, losing | present, **climbing** | high, saturated | > 0 | ≈ 0 | 0 |
| **Aggregate blocked** — relay healthy, one chain stuck behind a failure | present, **climbing** | normal | > 0 | ≈ 0 | **> 0** |
| **Destinations stopped** (part of the broker does not answer) | present, **climbing** | the healthy destinations' share, or ≈ 0 with a very large backlog | > 0 | ≈ 0 | 0 |

The last case is the one `destination.stopped` > 0 names; without it the row reads as an under-provisioned relay, or
as a stalled one whose cycle age does not climb.

The second and the third separate cleanly, because throughput and backlog age are independent signals: an age
that climbs *while the relay publishes at full rate* means too little relay for the load, whereas an
age that climbs while nothing is published means the relay is wedged (broker unreachable, DB
contention, buckets uncovered). **`workers.cycle_age_seconds` reaches the same conclusion more
directly**, without needing that correlation: an under-provisioned worker is still completing claim
cycles (it is busy, just outpaced), so the gauge stays near zero, while a genuinely stalled worker —
blocked in a database call, a broker handshake that never completes, a poison iteration that always
throws before finishing — stops advancing it entirely. It is also the one gauge in this table that
`workers.active` cannot substitute for: a thread stuck inside a blocking call is still alive.

The blocked aggregate is the case `lag.age_seconds` alone cannot express at all, and the reason
`blocked.count` exists: the age climbs exactly as it does under a genuine stall, but throughput is
normal and nothing about the relay is wrong. It never resolves on its own, either — unlike the
others, waiting does not help, because no relay will ever claim a row behind a `FAILED` head.

The first case is different in kind: it is diagnosed from the **presence** of the series, never from
its value, and presence is ambiguous — a missing series equally means the relay has not started yet,
was disabled (`tandem.relay.enabled=false`), refused to start on a failed invariant, has no metrics
adapter wired at all, or the whole application is down. Two correlations disambiguate it: the
application's own liveness signal, and `tandem.relay.config.invalid`, which is recorded **once at
startup even on the failure path**, before the relay aborts — so it is present exactly in the
"refused to start" case and absent in the others. The startup window itself is narrow by design: the
first reading is taken when the relay starts, not one `metricsInterval` later, so a healthy
just-started relay does not masquerade as an absent one.

## 5. Detecting an absent relay from outside the process

Detecting an absent relay from outside the process does not depend on the coordination mode
(HLD §3.2; HLD-admin-api §4.1). Every relay instance heartbeats a shared `tandem_meta` row on its
maintenance cadence, under **both** coordination modes, so `GET /relay/status` reports
`state: DOWN` once that heartbeat goes stale, without reaching the relay process at all (a
standalone admin computes it from the database and needs no in-process witness). Application-level
liveness (`WorkerPool.status()`) is still the faster signal for the local case; the Admin API's
`DOWN` is for an external observer with no other way to tell.

