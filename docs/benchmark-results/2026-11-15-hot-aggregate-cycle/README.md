# Hot aggregate cycle: where the time goes, and a tighter cycle

> **Note.** This folder records measurements made on a development branch, through switches (system properties
> and instrumentation) that no longer exist in Tandem. The scripts and property names below refer to that branch and do
> not run against a release. The shipped result, and the measurements it rests on, are in
> [LLD-jdbc §3.3](../../LLD-jdbc.md#33-poll-claim-outboxstoreclaimbatch-q9-tx1-q11-e2).

Spike toward 1.1, on top of the adaptive claim (10 ms threshold). In S3 harsh (400 events/s for 60 s, 80 percent on
one aggregate) the hot aggregate drains at about 40 events/s, one row per cycle of about 25 ms, because its next row
becomes claimable only once the previous one is DONE. This measures that cycle phase by phase, then tightens it
without changing the guarantee (one row per aggregate in flight, no run claim, no pipelining).

**Result**: three changes to the worker loop take the cycle from 25 ms to 4 ms and the hot drain from 38 to 40
events/s to 229 to 246 events/s; the queue S3 leaves behind empties 55 to 65 s after the load stops, where today it
still holds 6000 to 9000 rows at the 300 s drain timeout. In steady state (S2 400/s) the median latency drops by 2
ms and transactions per event by 16 percent, and p99 rises by 2 to 12 ms: the completion's wake brings the idle
backoff forward. A fourth switch, which keeps a cycle that wrote acks from advancing that backoff (K), gives p50 /
p99 of 10 / 51 to 52 ms against today's 14 / 54 to 57, with the hot drain unchanged. Duplicates, loss and ordering
violations: 0 in every run. Doubling the per-aggregate claim's stay while the id-ordered claim stays slow over the
hot chain (R) takes the time lost to that claim's retries from 13 to 16 percent of the drain to 1.4 to 3.3, and the hot
drain to 270 and 313 events/s (K 212 and 257 in the same session), with S2 unchanged: not yet the 320 events/s
offered. Claiming up to 16 consecutive rows of an aggregate at once and sending them one after another (C) delivers
the whole hot load during the load (257 to 270 events/s, all the harness's writer produces even at 800/s asked), hot
p99 22 to 24 ms against about 55 s, the queue never growing, S2 unchanged; with a backlog it drains one aggregate at
780 to 870 events/s. Where PostgreSQL's CPU goes in S3 harsh (step 8): about three quarters of it is the harness's
writers queued on one row of its own table, not Tandem's statements; without that queue S3 costs PostgreSQL less per
event than S2. With the harness's generator taking its row lock in one statement (step 9), a write holds the row 2.2
ms instead of 3.4, the warm-up queue drains 15 to 19 s into the window, and from then on the writer commits 400/s,
Tandem delivers all of it (hot p50 / p99 7 / 25 to 28 ms) and PostgreSQL uses about 2 ms per event. A snapshot held
open by another session (step 10) makes every claim step over the row versions written since it was taken: the hot
worker's claim grows linearly, by about 2 µs per hot event written since (0.5 ms per second of the snapshot's age at
240 hot events/s), PostgreSQL's CPU per event triples at 300/s and grows six times in S2, where latency suffers most;
at an equal hot rate of 40/s main's claim turns it into a backlog once the snapshot is 35 to 41 s old and the run claim does not. Index
scans undo most of it within a second of the release, autovacuum the rest at its next pass. Of arm C's six switches
(step 11), the run claim alone does not keep the result: it delivers the hot load but carries the warm-up's backlog
of 700 to 900 hot rows until the writer's queue drains, and in steady state its median is 21 to 22 ms against C's 6
to 9; the run claim with done and claim, wake on completion, the ack keeping the poll floor and no reclaim after a
partial claim matches C in S3 and S2, and the stay backoff adds nothing measurable. Step 12 makes those four switches the worker's
only cycle, drops the stay backoff and keeps `claimRun` (default 1) as the one knob: with `claimRun=16` it matches the
five-switch arm in S3 and S2, and the default run of 1 does what arm K did.

| S3 harsh, drain after the load stops | A: spike as it is | B: tightened cycle |
|---|---|---|
| Hot drain rate (events/s) | 38.1, 40.1 | **245.9, 228.7** |
| Rows still queued at the end (300 s drain timeout) | 9039, 6314 | **0, 0** (emptied after 55, 65 s) |
| Hot cycle: mean / p50 / p99 (ms) | 26.2 / 22.8 / 177, 25.0 / 22.2 / 146 | **4.1 / 3.3 / 9.3, 4.4 / 3.3 / 7.8** |
| Claims per event delivered | 3.70, 3.64 | **1.28, 1.30** |
| Commits per event delivered | 4.81, 4.73 | **1.31, 1.33** |
| Hot events delivered in the window (`hot_n`) | 2620, 1334 | 2814, 4690 |
| Hot latency p50 / p99 (s) | 40.1 / 65.4, 40.3 / 70.6 | 30.9 / 59.6, 46.4 / 52.8 |
| Cold latency p50 / p99 (ms) | 22.7 / 124, 27.7 / 226 | 28.5 / 558, 25.7 / 244 |
| Writer during the load: commits/s, write p50 (ms) | 388 / 2.6, 324 / 45.7 | 292 / 56.8, 352 / 8.2 |

| S2 400/s, 120 s, 8 workers | A | B |
|---|---|---|
| Latency p50 / p99 (ms) | 13.7 / 56.8, 14.3 / 56.8, 13.9 / 52.7 | **11.8** / 68.3, **11.5** / 64.4, **12.1** / 59.1 |
| Transactions per event | 3.07, 3.04, 3.06 | **2.57, 2.59, 2.55** |
| Claims per event | 1.45, 1.42, 1.43 | 1.55, 1.58, 1.53 |
| Claim ms per call (database) | 0.135, 0.142, 0.116 | 0.123, 0.110, 0.118 |
| WAL per event (bytes) | 3544, 3687, 3770 | 3683, 3680, 3591 |

## The cycle today (step 1)

`CycleTiming` (spike, `-Dtandem.spike.cycleTiming=true`, nothing allocated when off) follows every row of one
aggregate (`tandem.spike.cycleTiming.aggregate`) from the mark DONE of its predecessor to its own, and splits that
interval into five phases that add up to it: the **gap** before the claim that returns the row, that **claim**
(as the worker sees it: connection, statement, commit), **send to ack**, **ack to flush** (until the worker starts
the write that marks it DONE), and that **mark DONE**. It also times every claim, mark DONE and wait of each worker
and logs them per 10 s window at `INFO`. Measured over the drain, when the hot aggregate is the only work left; four
runs of the spike as it is (`step1-runs/` S3Ca, S3Cb, and the A runs of step 3), all alike:

| Phase | Mean (ms) | p50 (ms) | Share of the drain | What it is |
|---|---|---|---|---|
| Gap before the claim | 11.2 to 12.0 | 11.1 to 11.7 | 46% | the idle wait: poll floor, 10 ms ± 20% |
| Claim returning the row | 2.2 to 2.3 | 1.9 to 2.1 | 8 to 9% | |
| Send to ack | 1.3 to 1.4 | 1.3 | 5% | `linger.ms` 0 |
| Ack to flush | 7.9 to 8.9 | 5.3 to 5.5 | 32 to 34% | an empty claim, then the 5 ms draining pause |
| Mark DONE | 1.9 | 1.8 to 1.9 | 7 to 8% | |
| **Cycle** | **24.7 to 26.2** | **21.9 to 22.8** | | p99 145 to 177 ms |

Per cycle the worker runs 2 claims (1.00 to 1.01 of them empty) and waits twice, 16.7 to 17.9 ms in all: two
thirds of the cycle is spent asleep.

The loop claims, then flushes. A hot cycle is therefore: the claim returns the head; the next claim, at once, finds
nothing because the head is still IN_FLIGHT; the draining pause of 5 ms; the flush writes the ack, which arrived
1.3 ms after the send, and leaves nothing in flight; that counts as an idle cycle, so the worker waits the poll
floor; only then does a claim find the successor.

The p99 comes from elsewhere: once a second the adaptive claim tries the id-ordered claim again, which over the hot
chain takes 130 to 330 ms (the empty claims' p99 in the window lines) and lands on the cycle that runs it. Cycles
over 50 ms are 13 to 15% of the drain time.

The hypothesis this started from, checked against those numbers:

- **One row every second claim**: confirmed, one empty claim per cycle. Its own cost is small (median under 1 ms),
  but it is the claim the slow id-ordered retry usually falls on.
- **The 5 ms draining pause is not ended by the ack**: confirmed. The ack arrives about 1.3 ms after the send and
  waits out the rest of the pause, about 3.5 ms per cycle.
- **Two commits per hot event**: confirmed (the claim and the mark DONE), but each costs about 2 ms: a fifth of the
  cycle, not its main cost.
- **`linger.ms` 5 ms**: wrong for this harness. Its Tandem arm runs kafka-clients 3.9.2 (the harness's
  `tandem-benchmark` distribution) and sets no `linger.ms`, so it is 0, and send to ack takes 1.3 ms.
- **Not in the hypothesis, and the largest phase**: the poll floor wait after the flush that settles the last
  in-flight row, 11 to 12 ms per cycle, nearly half of it.

## The tightened cycle (B)

Step 12 folded `wakeOnCompletion`, `doneAndClaim`, `noReclaimAfterPartial` and `ackKeepsPollFloor` into the
worker's one cycle, removed `claimStayBackoff` and left `claimRun` as the only switch of the cycle; the sections
before step 12 describe the tree at the commit that measured them.

Three switches, each a system property, all off by default:

- **`tandem.spike.wakeOnCompletion`**: the completion handler, after enqueueing the outcome, signals its worker's
  wakeup slot (`WorkerWakeups.wakeWorker`), which ends the worker's wait at once. The completion still only enqueues
  and sets a flag; it never touches the database.
- **`tandem.spike.doneAndClaim`**: each cycle writes the acks first and then claims, both statements in one
  transaction (`JdbcOutboxStore.markDoneAndClaim`, package private). Two statements, not one: under READ COMMITTED
  the claim's snapshot sees the transaction's own mark DONE, so it finds the successor. The mark DONE keeps its
  lease fence; a failure rolls back both, keeps the acks for the next cycle and claims nothing; the ordering detector
  runs after the commit. A cycle with acks to write claims even when the draining ramp says the claim is not due,
  since an ack is what frees the next row. Any other `OutboxStore` gets the same order in two transactions.
- **`tandem.spike.noReclaimAfterPartial`**: after a claim that filled less than its capacity, with its rows still in
  flight, the worker takes the draining pause (the claim stays due) instead of claiming again at once. A claim that
  left room returned every claimable row of its buckets, so the immediate one can only find a row written in the
  last few milliseconds; another aggregate's new row waits at most 5 ms longer, less when a completion ends the
  pause, and a full batch is still followed by a claim at once.

What one switch alone buys in S3 (one run each, same session):

| | A | wake on completion | done and claim | no reclaim after partial | all three (B) |
|---|---|---|---|---|---|
| Hot drain rate (events/s) | 38.1, 40.1 | 58.3 | 77.2 | 39.0 | 245.9, 228.7 |
| Cycle mean / p50 (ms) | 26.2 / 22.8 | 17.2 / 16.6 | 13.0 / 10.2 | 25.6 / 22.1 | 4.1 / 3.3 |
| Empty claims per cycle | 1.01 | 1.88 | 1.00 | 1.00 | 0.00 |
| Waits per cycle, ms waited | 1.98, 17.9 | 1.88, 10.3 | 1.00, 7.1 | 2.00, 17.7 | 1.00, 0.86 |

- **Done and claim** removes the gap: the ack is written by the cycle that claims, so the successor is found at once.
  What it leaves is the empty claim and the 5 ms pause.
- **Wake on completion** ends the pause when the ack lands, but alone the flush still follows a claim that cannot
  see the successor, then the poll floor wait: more empty claims, half the gain.
- **No reclaim after partial** does nothing alone: in the claim-then-flush loop the empty claim only moves to after
  the pause.
- **Together** they compose: the claim returns the successor, the worker waits for its ack (0.86 ms of wait per
  cycle), the completion wakes it, and one transaction marks it DONE and claims the next row. The B cycle is
  claim and commit 2.3 ms (p50 1.5), send to ack 0.9, mark DONE statement 0.85, ack to flush 0.03, gap 0.

In S2 one run each: wake on completion alone raises claims per event to 2.04 and transactions per event to 3.67 (a
claim on every completion); done and claim alone gives p50 / p99 10.0 / 54.2 ms with 2.99 transactions per event; no
reclaim after partial alone 10.7 / 56.2 ms. Together they bring transactions per event below A's (2.55 to 2.59).

## The idle backoff after an ack (K)

In S2 each worker receives about 50 events/s and, after every claim that returned rows, climbs the idle backoff
again: waits of 10, 20, 40, 80 ms (poll floor 10 ms, factor 2, ± 20%). The latency tail is the rows that arrive
during the 40 and 80 ms waits. In A about 9 ms pass between the claim and the first of those waits (the empty claim,
the 5 ms draining pause, the flush); with wake on completion the ack ends the pause after 1.3 ms, so the first wait
starts about 5 ms sooner. The first claim after a delivery comes sooner, which is the lower p50, and so do the long
waits, which more rows then fall into: that is B's higher p95 and p99. Nothing in the database differs: write
latency is the same in both arms and the per-second p99 is higher throughout, not in a few stalled seconds.

`poll-ramp-sim.py` simulates one worker's loop with Poisson arrivals and fixed costs for the claim, the mark DONE and
the ack, and nothing else. At 50 events/s per worker it reproduces the measured differences between the switches:

| S2 400/s | p50 measured / simulated (ms) | p95 measured / simulated (ms) | Claims per event, measured / simulated |
|---|---|---|---|
| A | 13.7 to 14.3 / 13.2 | 35 to 37 / 38.2 | 1.42 to 1.45 / 1.49 |
| Wake on completion alone | 13.2 / 11.9 | 42.2 / 40.9 | 2.04 / 2.04 |
| Done and claim alone | 10.0 / 9.6 | 37.4 / 39.3 | 1.98 / 2.05 |
| No reclaim after partial alone | 10.7 / 10.4 | 38.5 / 38.6 | 1.43 / 1.43 |
| B | 11.5 to 12.3 / 11.3 | 40 to 41 / 41.5 | 1.51 to 1.58 / 1.56 |

Its p99 is about 10 ms above the measured one in every arm (65 for A, 71 for B), so it accounts for the difference
between arms, not for the absolute value.

**`tandem.spike.ackKeepsPollFloor`** (K, off by default): a cycle that wrote outcomes and claimed nothing, with
nothing left in flight, waits its idle delay without advancing the backoff. Such a cycle says that the rows just
settled have no successor yet, not that the worker's buckets are quiet; the backoff grows from the first claim that
finds nothing after that wait, so the waits become 10, 10, 20, 40, 80 ms. Measured with `run-step4.sh`, same build,
one session, S2 in the order A B K K B A and S3 harsh in the order B K K B:

| S2 400/s, 120 s, 8 workers | A | B | K: B and the backoff switch |
|---|---|---|---|
| Latency p50 (ms) | 14.3, 13.9 | 12.3, 12.1 | **9.9, 10.0** |
| Latency p95 (ms) | 37.2, 37.0 | 41.1, 41.0 | **31.7, 32.3** |
| Latency p99 (ms) | 56.5, 54.1 | 60.0, 58.2 | **51.2, 51.9** |
| Latency mean (ms) | 16.2, 15.8 | 15.7, 15.5 | **12.4, 12.6** |
| Claims per event | 1.43, 1.43 | 1.51, 1.54 | 1.79, 1.80 |
| Transactions per event | 3.04, 3.05 | **2.51, 2.54** | 2.80, 2.80 |
| Claim ms per call (database) | 0.257, 0.116 | 0.134, 0.114 | 0.112, 0.111 |
| WAL per event (bytes) | 3767, 3655 | 3611, 3495 | 3557, 3562 |

| S3 harsh | B | K |
|---|---|---|
| Hot drain rate (events/s) | 258.8, 245.7 | 245.1, 237.2 |
| Queue emptied after (s) | 67, 64 | 65, 67 |
| Hot cycle mean / p99 (ms) | 3.9 / 7.7, 4.1 / 8.3 | 4.1 / 7.3, 4.2 / 7.9 |
| Commits per event delivered | 1.29, 1.30 | 1.29, 1.31 |
| Cold latency p50 / p99 (ms) | 25.4 / 156, 25.8 / 166 | 22.0 / 202, 22.1 / 196 |

- **K is below A at every percentile in S2**, for one more claim every four events than B (the simulation predicted
  9.5 / 35.9 / 61.6 ms and 1.84 claims per event), and still 8 percent fewer transactions per event than A.
- **The hot drain does not change**: the hot worker's cycles all claim a row, so they never reach the idle backoff.

## Fewer retries of the id-ordered claim (R)

In K's drain the hot worker runs the id-ordered claim again every 1.2 to 1.3 s, as soon as its 1 s stay on the
per-aggregate claim ends; over the hot chain that claim takes 180 to 310 ms, returns the head (one row, so it is
nearly empty) and starts the next stay. In S3Ka and S3Kb these are the 39 cycles over 50 ms, 15.4 and 15.2 percent of
the drain time.

**`tandem.spike.claimStayBackoff`** (R, off by default): when the id-ordered claim run because a stay ran to its end
is slow and nearly empty again, the next stay is twice the last one, up to 16 s (16 scan windows); any other switch
to the per-aggregate claim starts a stay of 1 s, so a fast or full id-ordered claim resets it. A stay longer than 1 s
also ends at the first per-aggregate claim slower than the 10 ms threshold, not only at one as slow as the claim that
started it: a stay of up to 16 s must not outlive a per-aggregate claim that stopped being cheap (many aggregates
queued, as after an outage). The first 1 s stay keeps today's rules. Unset, every stay is 1 s and the decisions are
the same as K's. Measured with `run-step5.sh`, same build, one session, S3 harsh in the order K R R K, then S2 in the
order K R R K:

| S3 harsh | K (S3Kc, S3Kd) | R (S3Ra, S3Rb) |
|---|---|---|
| Hot drain rate (events/s) | 212.4, 257.3 | **270.3, 313.4** |
| Queue emptied after (s) | 70, 68 | **57, 50** |
| Hot cycle mean / p50 / p99 (ms) | 4.71 / 3.55 / 8.2, 3.89 / 3.09 / 4.8 | 3.70 / 3.36 / 7.1, 3.19 / 3.05 / 6.6 |
| Cycles over 50 ms in the drain: count, share of the drain time | 38, 13.4%; 49, 15.8% | **8, 3.3%; 3, 1.4%** |
| Claims run id-ordered, all workers: share, database ms per call | 15.4%, 7.65; 13.2%, 8.09 | 10.3%, 4.77; 9.4%, 4.93 |
| Claims / commits per event delivered | 1.30 / 1.32, 1.27 / 1.29 | 1.25 / 1.28, 1.20 / 1.21 |
| Cold latency p50 / p99 (ms) | 23.7 / 406, 23.2 / 220 | 24.8 / 369, 21.5 / 193 |
| Writer during the load: commits/s, write p50 (ms) | 338 / 26.8, 381 / 3.3 | 373 / 4.6, 332 / 46.5 |

| S2 400/s, 120 s, 8 workers | K (S2Kc, S2Kd) | R (S2Ra, S2Rb) |
|---|---|---|
| Latency p50 (ms) | 10.1, 10.2 | 10.1, 10.1 |
| Latency p95 (ms) | 32.6, 32.1 | 32.7, 32.1 |
| Latency p99 (ms) | 52.2, 50.7 | 52.2, 51.7 |
| Claims per event | 1.79, 1.77 | 1.79, 1.79 |
| Transactions per event | 2.81, 2.78 | 2.80, 2.80 |
| Claim ms per call (database) | 0.104, 0.110 | 0.113, 0.102 |

Duplicates, loss and ordering violations: 0 in all eight runs.

- **320 events/s was not reached**: R drains the hot aggregate at 270 and 313 events/s, K at 212 and 257 in the same
  session (K gave 237 and 245 in step 4). The spread between two runs of one arm is as large as the gain, so two runs
  per arm show the direction, not its size; the share of the drain spent in slow cycles (14 to 16 percent against 1.4
  to 3.3) is the measured effect.
- **The retries that remain**: in S3Ra the drain's slow cycles come 15 to 16 s apart until one cycle of 55 ms, 22 s
  into the drain, ends the stay (a per-aggregate claim over 10 ms, or the stall that made the cycle slow); the stays
  then grow again from 1 s, which costs five retries. In S3Rb the drain has three, 16 s apart. During the load the
  slow cycles still come every 1.5 to 2 s in R; the gain is in the drain.
- **S2 does not change**: every number is within the spread of K's runs, and the id-ordered claim is 92 to 94
  percent of the claims in both arms: in steady state the workers stay on it.
- **What it leaves**: without its retries the hot cycle is the serial round trips of K, 3.0 to 3.4 ms at the median.

## Several rows of one aggregate per claim (C, step 6)

**`tandem.spike.claimRun`** (C, unset or 1 by default: one row per aggregate, exactly as before) is the longest run of
one aggregate's rows a claim takes together. The claim finds and locks the heads as before; each head then brings the
rows that follow it in its aggregate's chain, in id order, while they are PENDING and due, and stops at the first row
that is not (IN_FLIGHT, FAILED, not due yet). The whole claim stays within the worker's capacity, every head first,
then every run's second row, and so on. The worker sends a run's rows one after another, each once the previous one
was acknowledged (the next send runs on a thread of the worker's own, never on the producer's completion thread),
while runs of different aggregates go out side by side. A run's acknowledged rows go to the mark DONE together, in the
existing mark DONE and claim transaction. A failed row is handled as any failed row (attempt counted, retry delay);
the rows after it are never sent and go back to PENDING with no attempt counted, fenced on their lease. No row of a
run is sent once the lease may no longer cover a whole delivery timeout (`rowLease - delivery.timeout.ms` after the
claim started), so a run never outlives its lease; a lease that expires anyway is reclaimed row by row as today. Arm C
is R with `tandem.spike.claimRun=16`: on a hot chain a run of 16 costs about 12 ms of sends (0.75 ms each) plus one
claim and one mark DONE, which puts the hot drain near 800 events/s, against 600 with 8 rows and 700 with 32; 16
also bounds what a crash can deliver twice per aggregate and the share of a worker's 100 rows one aggregate can hold.

Measured with `run-step6.sh`, on three builds in turn, each in one session in the order R C C R for S3 harsh and S2.
The first two builds collapsed under S3 (below); the third is arm C as it stands.

| S3 harsh (400/s offered, 60 s), third build | R (S3Rg, S3Rh) | C (S3Va, S3Vb) |
|---|---|---|
| Writer during the load: commits/s, write p50 (ms) | 323 / 48.8, 369 / 5.6 | 333 / 46.0, 321 / 49.0 |
| Hot events delivered per second during the load | 51.8, 81.1 | **267.8, 257.4** |
| Queue growth during the load (rows/s) | 206.0, 213.7 | **-0.1, 0.0** (never grew) |
| Hot latency p50 / p99 | 33.7 s / 59.9 s, 48.7 s / 53.7 s | **9 / 22 ms, 10 / 22 ms** |
| Queue emptied after the load stopped (s) | 55, 53 | **0, 0** (0.11 s) |
| Hot drain after the load (events/s) | 288.3, 311.0 | nothing left to drain |
| Mean run length: all claims, hot aggregate | 1.00, 1.00; 1.00, 1.00 | 2.01, 2.48; 2.04, 2.54 |
| Claims per event delivered, during the load | 2.34, 2.10 | 1.04, 1.05 |
| Database transactions per event delivered, writers included, during the load | 5.11, 4.51 | 2.05, 2.06 |
| Claims / transactions per event in the drain | 1.22 / 1.27, 1.23 / 1.25 | no drain |
| Slowest id-ordered claim (ms) | 1281, 644 | 8.0, 7.4 |
| Cold latency p50 / p99 (ms) | 24.4 / 432, 23.5 / 245 | 20.2 / 111, 20.4 / 111 |

| S3 at 800/s offered, C only, third build | S3Ha | S3Hb |
|---|---|---|
| Writer during the load: commits/s, write p50 / p99 (ms) | 337 / 50.4 / 530 | 324 / 52.8 / 534 |
| Hot events delivered per second during the load | 270.3 | 259.3 |
| Queue growth during the load (rows/s), emptied after (s) | -0.1, 0 | -0.1, 0 |
| Hot latency p50 / p99 (ms) | 10 / 24 | 11 / 24 |
| Mean run length: all claims, hot aggregate | 2.20, 2.92 | 2.20, 2.90 |
| Claims, database transactions per event during the load | 0.98, 1.99 | 1.01, 2.01 |
| Cold latency p50 / p99 (ms) | 18.6 / 111 | 21.2 / 111 |

| S2 400/s, 120 s, 8 workers | R (S2Rc, S2Rd, S2Re, S2Rf, S2Rg, S2Rh) | C (S2Ca, S2Cb, S2Ga, S2Gb, S2Va, S2Vb) |
|---|---|---|
| Latency p50 (ms) | 10.1, 10.1, 10.1, 10.1, 10.2, 10.1 | 10.0, 10.1, 10.1, 10.1, 10.1, 10.1 |
| Latency p95 (ms) | 33.3, 33.2, 32.3, 32.4, 32.0, 32.6 | 32.1, 32.6, 32.3, 32.5, 32.4, 32.1 |
| Latency p99 (ms) | 53.1, 52.0, 52.4, 51.8, 51.1, 52.6 | 51.4, 51.7, 51.2, 51.5, 50.8, 51.8 |
| Claims per event | 1.77, 1.79, 1.76, 1.76, 1.78, 1.78 | 1.79, 1.77, 1.77, 1.78, 1.78, 1.78 |
| Transactions per event | 2.78, 2.80, 2.78, 2.78, 2.79, 2.79 | 2.79, 2.79, 2.78, 2.79, 2.79, 2.79 |
| Claim ms per call (database) | 0.115, 0.119, 0.105, 0.111, 0.105, 0.105 | 0.120, 0.131, 0.122, 0.120, 0.134, 0.132 |
| Mean run length | 1.00 in every run | 1.00 in every run |

Duplicates, loss and ordering violations: 0 in all 27 runs of the step (the diagnostic run S3Xa included).

- **320 events/s was not offered, so it could not be reached.** The harness serialises writers of one aggregate on
  its row, and S3 commits 320 to 380 events/s whatever the rate asked for (800/s gives 324 and 337), so the hot
  aggregate is offered at most 255 to 270 events/s. C delivers all of it during the load, the queue never grows, and
  the hot p99 is 22 to 24 ms where R's is about 55 s; R delivers 52 to 81 hot events/s during the load and lets the
  queue grow by 206 to 214 rows/s. Where C tops out on one aggregate shows only where a backlog formed, in the drains
  of the first two builds below: **780 to 870 hot events/s sustained over 12 to 15 s, single seconds up to 976**, in
  runs of 16 (about 18 ms per run: claim 2 to 3 ms, 16 sends of 0.75 ms, mark DONE 1 ms).
- **S2 does not change**: no run forms there (a head's next row is not yet written when it is claimed), every latency
  is within R's spread, and the only difference is the run SQL's own cost, 0.120 to 0.134 ms per claim against 0.105
  to 0.119.
- **Fewer claims during the load**: in S3 C claims once per event delivered where R claims 2.1 to 2.3 times.

**The first two builds collapsed, both on the planner.** With the first build (S3Ca, S3Cb) and the second (S3Ga, S3Gb)
C kept up at first, then, 24 to 35 s into the measured load (to the 5 s of the sampler), the hot worker's id-ordered claim took 14 to 88 s for a single
statement (R's slowest in the same sessions: 0.4 to 1.3 s). During it that worker marks nothing DONE (the mark DONE
shares the claim's transaction) and claims nothing, so the hot aggregate stalls, cold rows of that worker's buckets
wait (cold p99 2.5 to 18.3 s), and the queue empties only after 19 to 94 s. A diagnostic run with `auto_explain`
(`run-diag6.sh`, S3Xa, not in the tables: `auto_explain` instruments every statement) caught the plan: statistics
taken before the hot aggregate existed estimate one row for it, so both probes of the run claim, the head gate and
the run's next rows, used the unique `(aggregate_id, seq)` index and a sort, reading every row of the aggregate, DONE
rows included, once per probe: 1098 probes, 21.3 million buffers, 15.3 s for one claim. Offline (`step6-explain/`)
the planner chose the partial `(aggregate_id, id)` index instead and the plan could not be reproduced; what was
reproduced is the second build's target, the head gate's `NOT EXISTS` scanning the aggregate's index range upwards
through the entries of rows already DONE, which with a snapshot held open from before 9000 hot rows were marked DONE
costs 8.0 s and 1.93 million buffers for one claim (`deadhot-held.sql`), against 0.11 s asked backwards. The third
build writes both probes as row comparisons, `(aggregate_id, id) < (o.aggregate_id, o.id)` in descending order for the
gate and `> (c.aggregate_id, c.id)` for the run, which only `idx_tandem_outbox_aggregate` can serve: no estimate can
send them to another index, and every plan measured offline is an index-only backward scan of that index. Only the
run claim's SQL has them; `CLAIM_SQL`, the default claim, keeps its `NOT EXISTS`, exposed to both effects (R's slowest
claims, 0.4 to 1.3 s, are the same gate at a lower rate of DONE rows).

| S3 harsh, first two builds | R (S3Rc, S3Rd, S3Re, S3Rf) | C first build (S3Ca, S3Cb) | C second build (S3Ga, S3Gb) |
|---|---|---|---|
| Hot events per second during the load | 86.6, 83.8, 88.6, 89.7 | 81.6, 98.5 | 110.8, 87.3 |
| Hot latency p50 / p99 | 51.4 / 52.4 s, 38.8 / 53.3 s, 41.9 / 52.1 s, 45.4 / 52.1 s | 76 ms / 5.4 s, 40 ms / 3.5 s | 51 ms / 4.5 s, 57 ms / 1.9 s |
| Slowest id-ordered claim (s) | 0.82, 0.69, 0.41, 0.70 | 45.3, 41.0 | 87.8, 37.0 |
| Queue emptied after the load stopped (s) | 50, 53, 52, 52 | 45, 34 | 94, 19 |
| Cold latency p99 (ms) | 327, 185, 192, 215 | 15213, 9486 | 18334, 2499 |
| Mean hot run length during the load, in the drain | 1.00, 1.00 | 10.7, 16.0; 9.3, 16.0 | 10.0, 16.0; 10.0, 16.0 |

CPU and memory from `<label>_resources.csv`, over the measured window and the drain (from the end of the warmup to
the last second an event was received). The harness JVM holds the relay and the load generator together, so the
relay's own CPU and heap are not isolated; CPU is in percent of one core, CPU per event is CPU time over the events
received in that window, which compares arms that deliver at different rates over windows of different lengths.

| S3 harsh | Window (s), events | JVM CPU %, ms/event, mem mean / max (MB) | PostgreSQL CPU %, ms/event, mem mean / max | Kafka CPU %, ms/event, mem mean / max |
|---|---|---|---|---|
| R S3Rc | 110, 24885 | 39, 1.73, 236 / 246 | 166, 7.36, 184 / 195 | 39, 1.75, 680 / 1034 |
| C1 S3Ca | 104, 19311 | 37, 1.98, 245 / 254 | 244, 13.17, 220 / 232 | 39, 2.08, 519 / 580 |
| C1 S3Cb | 92, 18738 | 39, 1.89, 248 / 252 | 278, 13.64, 209 / 229 | 38, 1.89, 619 / 1000 |
| R S3Rd | 112, 25647 | 37, 1.64, 237 / 239 | 132, 5.77, 186 / 200 | 37, 1.62, 542 / 792 |
| R S3Re | 112, 26104 | 39, 1.65, 243 / 249 | 126, 5.40, 183 / 195 | 38, 1.65, 555 / 988 |
| C2 S3Ga | 152, 19219 | 24, 1.91, 239 / 249 | 211, 16.72, 220 / 233 | 23, 1.78, 576 / 629 |
| C2 S3Gb | 78, 19697 | 44, 1.73, 256 / 259 | 264, 10.47, 212 / 231 | 50, 1.99, 510 / 607 |
| R S3Rf | 110, 25491 | 35, 1.52, 240 / 242 | 128, 5.52, 185 / 197 | 36, 1.56, 672 / 992 |
| R S3Rg | 114, 22506 | 38, 1.93, 231 / 239 | 184, 9.30, 182 / 193 | 41, 2.06, 562 / 653 |
| **C S3Va** | 59, 19724 | 60, 1.81, 261 / 266 | 250, 7.49, 212 / 265 | 78, 2.33, 589 / 721 |
| **C S3Vb** | 59, 18937 | 59, 1.84, 241 / 242 | 256, 7.96, 211 / 244 | 76, 2.35, 696 / 1000 |
| R S3Rh | 111, 25128 | 37, 1.64, 247 / 256 | 143, 6.31, 187 / 250 | 36, 1.61, 507 / 652 |
| C S3Ha (800/s) | 59, 19940 | 67, 1.97, 239 / 241 | 247, 7.31, 205 / 250 | 88, 2.60, 513 / 596 |
| C S3Hb (800/s) | 59, 19169 | 60, 1.84, 236 / 241 | 249, 7.67, 208 / 256 | 60, 1.84, 578 / 914 |

| S2 400/s | Window (s), events | JVM CPU %, ms/event, mem mean / max (MB) | PostgreSQL CPU %, ms/event, mem mean / max | Kafka CPU %, ms/event, mem mean / max |
|---|---|---|---|---|
| R S2Rc | 120, 47964 | 46, 1.14, 247 / 253 | 94, 2.35, 199 / 247 | 50, 1.26, 802 / 837 |
| C1 S2Ca | 119, 47592 | 46, 1.14, 238 / 238 | 94, 2.36, 200 / 250 | 50, 1.26, 848 / 975 |
| C1 S2Cb | 119, 47599 | 49, 1.22, 240 / 241 | 97, 2.43, 200 / 250 | 48, 1.20, 798 / 1003 |
| R S2Rd | 119, 47598 | 50, 1.24, 229 / 231 | 93, 2.32, 192 / 241 | 45, 1.13, 758 / 1013 |
| R S2Re | 119, 47596 | 47, 1.18, 241 / 241 | 100, 2.51, 195 / 306 | 50, 1.25, 856 / 1015 |
| C2 S2Ga | 119, 47599 | 46, 1.14, 238 / 242 | 99, 2.48, 200 / 251 | 50, 1.26, 806 / 1000 |
| C2 S2Gb | 119, 47575 | 46, 1.15, 253 / 256 | 94, 2.35, 208 / 257 | 50, 1.24, 652 / 1002 |
| R S2Rf | 119, 47597 | 46, 1.14, 231 / 231 | 96, 2.40, 196 / 243 | 48, 1.20, 791 / 997 |
| R S2Rg | 119, 47597 | 48, 1.20, 244 / 247 | 94, 2.35, 193 / 247 | 49, 1.22, 823 / 1009 |
| **C S2Va** | 119, 47603 | 46, 1.14, 255 / 255 | 100, 2.51, 204 / 256 | 47, 1.17, 847 / 1015 |
| **C S2Vb** | 119, 47599 | 47, 1.18, 253 / 260 | 97, 2.43, 204 / 250 | 50, 1.25, 875 / 980 |
| R S2Rh | 119, 47599 | 45, 1.12, 251 / 255 | 92, 2.30, 193 / 252 | 48, 1.19, 754 / 1008 |

- **S3, per event**: C's JVM (1.81, 1.84 ms) and PostgreSQL (7.49, 7.96 ms) are within R's spread (1.52 to 1.93 and
  5.40 to 9.30 ms); per second they are higher (JVM 59 to 60 percent against 35 to 39, PostgreSQL 250 to 256 against
  126 to 184) because C delivers the whole load during the load instead of over the drain. Kafka costs more per
  event with C (2.33, 2.35 ms against 1.56 to 2.06): a run's rows go out one per request, never batched with the
  next row of the same partition. The collapsed builds spent 10.5 to 16.7 ms of PostgreSQL CPU per event, the slow
  claims.
- **S2**: no difference in CPU or memory beyond the spread of either arm.
- **Memory**: JVM means of 236 to 261 MB with C against 229 to 251 with R, all within one GC-driven range of a heap
  that also holds the load generator. The run claim does not raise the bound on what a worker holds: a run's rows
  count against `batchSize` from the claim until the run ends (`inFlight`), so a worker still holds at most
  `batchSize` claimed rows, payloads included, as before; a run's acknowledged rows are kept until the run ends, which
  is within that bound.

**What the run claim does to the guarantees.** Order per aggregate holds structurally as before: a run is contiguous
in its chain (the chain being the aggregate's unfinished rows, the rows the head gate looks at, so a DONE or DISCARDED
row is stepped over exactly as the gate steps over it), it is sent strictly in order, the next run of the aggregate is
claimable only once every row of the previous one has left IN_FLIGHT, and every way out of IN_FLIGHT is fenced on the
lease. After a crash, the rows of a run that were acknowledged but not yet marked DONE are delivered again after the
lease expires: up to a whole run, 16 rows per aggregate, where one row per aggregate was the bound before, in order
and behind nothing newer of that aggregate. Fairness between aggregates within a claim is breadth first (every head
before any run's second row); one aggregate can hold up to 16 of a worker's 100 rows, so other aggregates of the same
worker keep 84. The lease must cover the delivery timeout of every send of a run; the worker starts no send after
`rowLease - delivery.timeout.ms` from the claim (30 s with the defaults, against about 18 ms for a run of 16), and a
row that was not sent is released at once instead of waiting for the lease. Writers to one aggregate must stay
serialised (HLD 4.2) as before: a run widens the window in which a row committed late with a smaller id would be sent
after its successor.

## The normal case after the last changes (step 7)

S2 at 400/s for 120 s, R against C again, in the order R C C R (`run-step7.sh`, labels S2Ri, S2Ta, S2Tb, S2Rj), on
the working tree's build of the evening, to check that the day's last code changes left the normal case as it was.

| S2 400/s, 120 s, 8 workers | R (S2Ri, S2Rj) | C (S2Ta, S2Tb) | Step 6, all builds (R and C) |
|---|---|---|---|
| Latency p50 (ms) | 10.6, 10.3 | 10.4, 10.2 | 10.0 to 10.2 |
| Latency p95 (ms) | 33.5, 32.8 | 33.8, 32.8 | 32.0 to 33.3 |
| Latency p99 (ms) | 54.1, 52.4 | 54.1, 51.7 | 50.8 to 53.1 |
| Claims per event | 1.72, 1.76 | 1.74, 1.76 | 1.76 to 1.79 |
| Transactions per event | 2.74, 2.78 | 2.76, 2.79 | 2.78 to 2.80 |
| Claim ms per call (database) | 0.130, 0.124 | 0.159, 0.140 | 0.105 to 0.119 (R), 0.120 to 0.134 (C) |
| Mean run length | 1.00, 1.00 | 1.00, 1.00 | 1.00 |
| JVM CPU %, ms/event, mem mean / max (MB) | 59, 1.47, 222 / 224; 54, 1.35, 226 / 230 | 52, 1.30, 233 / 237; 48, 1.21, 234 / 236 | 45 to 50, 1.12 to 1.24, 229 to 255 / 231 to 260 |
| PostgreSQL CPU %, ms/event, mem mean / max | 109, 2.73, 199 / 244; 114, 2.84, 205 / 312 | 109, 2.72, 214 / 267; 101, 2.53, 207 / 265 | 92 to 100, 2.30 to 2.51, 192 to 208 / 241 to 306 |
| Kafka CPU %, ms/event, mem mean / max | 55, 1.38, 716 / 954; 56, 1.41, 689 / 714 | 54, 1.36, 709 / 944; 51, 1.27, 652 / 1002 | 45 to 50, 1.13 to 1.26, 652 to 875 / 837 to 1015 |

Duplicates, loss and ordering violations: 0 in all four runs; the writer committed 400 events/s in each.

- **Latency, claims and transactions are unchanged**: the second run of each arm is within step 6's range; the first
  run of each arm is 0.2 to 0.4 ms higher at p50 and about 1 ms higher at p95 and p99, R and C alike, so it is not
  the run claim. Claims and transactions per event are at or slightly under step 6's.
- **CPU is about 10 percent higher in all four runs, R and C alike**, in the JVM, PostgreSQL and Kafka, and the claim's
  database cost per call is higher in both arms too. Kafka does not run Tandem's code, so at least part of the shift
  is the session; whether any of it is the code was not measured (no run of an earlier build in this session).

## Where PostgreSQL's time goes with a hot aggregate (step 8)

With arm C, S3 harsh costs PostgreSQL about 250 percent of a core, 7.5 to 8 ms of CPU per event delivered, against
2.4 to 2.5 ms in S2, and the writer gets 314 to 340 commits/s of the 400 asked with a write p50 near 50 ms. Step 8
splits that time by statement and by process. **Answer: about three quarters of it is the harness's writers queued
in PostgreSQL on one row of the harness's own table, not the work of any statement.** Every hot write locks
`bench_aggregate`'s row of the hot aggregate (`SELECT ... FOR UPDATE`, then `UPDATE`, then Tandem's `INSERT`, then
`COMMIT`); with 32 connections, about 29 writers wait on that row at any moment, and handing a row lock down a queue
that deep costs PostgreSQL CPU in every waiting backend. Without the queue, S3 costs PostgreSQL less per event than S2.

### Runs

All on arm C unless said otherwise, with `run-diag8.sh`: `run-one.sh`'s instrumentation plus `diag8-sampler.sh`, which
reads every `pg_stat_statements` entry, the tables' and indexes' statistics and every server process's CPU from `/proc`
(user and system time), and samples `pg_stat_activity` every 50 ms; autovacuum runs and checkpoints are logged.

| Label | Run | Writer: commits/s, write p50 / p99 (ms) |
|---|---|---|
| S3Pa | S3 harsh, 400/s asked, 60 s | 281, 56.7 / 662 |
| S3Pb | S3 at 300/s asked, 60 s | 300, 2.8 / 21.9 |
| S3Pd | S3 at 300/s asked, 240 s | 300, 2.7 / 18.8 |
| S3Pc | as S3Pd, but the samplers read another PostgreSQL container (below): the harness's own files only | 300, 2.7 / 58.8 |
| S3Pm | S3 harsh, 400/s, the spike's switches off | 355, 18.6 / 475 |
| S2Pa | S2 at 400/s, 120 s | 400, 3.8 / 30.9 |
| S2Pn | S2 at 400/s, 120 s, `run-one.sh` (no step 8 sampler): the instrumentation's reference | 398, 3.3 / 9.4 |
| S3Pe | S3Pa again, on a quiet host | 302, 52.5 / 611 |
| S3Pf | S3Pb again, on a quiet host | 298 (300 once its warm-up queue drained, 5 s into the window), 2.8 / 262 |

**Host noise.** An unrelated macOS process used about one core of the host from about 21:32 to 23:12 local time, which
covers S3Pa, S2Pa, S3Pb, S3Pc, S3Pd, the start of S3Pm and the first pgbench runs of `step8-explain/`; S2Pn, S3Pe, S3Pf
and the repeated pgbench runs ran on a quiet host (checked with `ps` before each, noted in `runs/progress.txt`). The
conclusions that rest on writer throughput and latency were repeated: S3Pe gives what S3Pa gave (302 commits/s, write
p50 52.5 ms, 28.6 writers waiting, 7.54 ms of CPU per event, 219 percent of a core from `/proc`), S3Pf what S3Pb gave
(the warm-up queue drains and stays drained, 2.72 ms per event), and pgbench repeats within 5 percent (1 client 938
transactions/s, 0.47 ms of CPU each; 8 clients 1144, 1.01 ms; 32 clients 778, 3.12 ms, 243 percent; without the
INSERT, 32 clients 926, 2.87 ms; one client with the lean table 1.035 ms, without the INSERT 0.867 ms). The tables
below keep the first runs.

Duplicates, loss and ordering violations: 0 in every run (S3Pm leaves the hot queue the switches off always leave at
the drain timeout, `lost_minus_queued` 0).

**What the instrumentation costs.** The samplers' own backends use 3 to 5 percent of a core; in all, the step 8 runs show
PostgreSQL 13 to 15 percent of a core above the same run without them (S2Pa 142 against S2Pn 129; S3Pd 78 against S3Pc
63, `docker stats`). Every CPU figure of this section comes from instrumented runs except S2Pn's and S3Pc's. This
session also runs warmer than step 6 (S2Pn 129 percent against 92 to 100 for the same arm in step 6), so the step 8
runs are compared with each other. CPU from `/proc` counts the server's processes only and reads 15 to 20 percent below
`docker stats`, which also charges the container's kernel work (S3Pa: 211 against 266 percent).

CPU and memory from `<label>_resources.csv` (`docker stats`), over the measured window and the drain, as in step 6
(S3Pm's window runs to the 300 s drain timeout, so its per second figures are diluted and its per event figures are
over the few hot events it delivered):

| Run | Window (s), events | JVM CPU %, ms/event, mem mean / max (MB) | PostgreSQL CPU %, ms/event, mem mean / max | Kafka CPU %, ms/event, mem mean / max |
|---|---|---|---|---|
| S3Pa | 59, 16577 | 63, 2.23, 244 / 256 | 266, 9.46, 263 / 289 | 75, 2.69, 589 / 727 |
| S3Pe | 59, 17832 | 65, 2.17, 234 / 240 | 270, 8.93, 227 / 257 | 87, 2.89, 683 / 898 |
| S3Pb | 59, 17704 | 53, 1.77, 222 / 224 | 77, 2.57, 195 / 214 | 68, 2.27, 758 / 1001 |
| S3Pf | 59, 17637 | 56, 1.88, 228 / 238 | 89, 2.97, 196 / 218 | 66, 2.21, 708 / 845 |
| S3Pc | 239, 71677 | 39, 1.30, 236 / 238 | 63, 2.09, 232 / 301 | 43, 1.42, 897 / 1010 |
| S3Pd | 239, 71688 | 37, 1.24, 242 / 245 | 78, 2.61, 245 / 364 | 42, 1.39, 855 / 1003 |
| S3Pm | 364, 17657 | 12, 2.52, 227 / 232 | 80, 16.52, 198 / 251 | 11, 2.34, 597 / 650 |
| S2Pa | 119, 47556 | 61, 1.53, 241 / 244 | 142, 3.54, 225 / 339 | 68, 1.69, 780 / 1010 |
| S2Pn | 120, 47817 | 51, 1.28, 244 / 246 | 129, 3.23, 209 / 269 | 55, 1.38, 862 / 989 |

S3Pc's samplers attached to the idle offline PostgreSQL of `step8-explain/` (`tandem-step8`), which was running beside
the harness; `summarise.py` leaves that container out of the PostgreSQL figures, and the samplers now look only at
Testcontainers' containers.

### Per statement, S3 harsh at 400/s (S3Pa, measured window, 15180 events)

| Statement | Calls per event | Mean ms | Share of execution time | Execution µs per event | Rows per call | Buffers hit per event | Dirtied per event | WAL bytes per event |
|---|---|---|---|---|---|---|---|---|
| generator: `SELECT ... FOR UPDATE` on `bench_aggregate` | 1.00 | 104.4 | 99.0% | 104220 | 1.00 | 52.4 | 0.00 | 57 |
| relay: run claim, id-ordered (`CLAIM_RUN_SQL`) | 1.05 | 0.564 | 0.6% | 592 | 0.92 | 363.1 | 0.06 | 921 |
| Tandem write: `INSERT INTO tandem_outbox` | 1.00 | 0.178 | 0.2% | 178 | 1.00 | 16.0 | 0.36 | 1790 |
| relay: mark DONE | 0.45 | 0.220 | 0.1% | 99 | 2.22 | 16.2 | 0.04 | 692 |
| benchmark monitoring (lag probe, samplers) | 0.08 | 0.958 | 0.1% | 80 | 32.2 | 3.7 | 0.00 | 0 |
| generator: `UPDATE bench_aggregate` | 1.00 | 0.068 | 0.1% | 68 | 1.00 | 7.2 | 0.00 | 76 |
| relay: run claim, per aggregate | 0.03 | 0.995 | 0.0% | 27 | 1.14 | 19.5 | 0.00 | 29 |
| `BEGIN`, `COMMIT`, `SET` | 1.45 | 0.001 | 0.0% | 2 | | 0.0 | 0.00 | 0 |
| relay: lease reclaim | 0.001 | 0.135 | 0.0% | 0.1 | 0.00 | 0.1 | 0.00 | 0 |

No shared buffer was read from disk in any run (reads 0.00 per event). In SINGLE coordination there is no lease or
membership statement, and cleanup never runs in the harness (retention 14 days), so neither appears. The
`SELECT ... FOR UPDATE`'s time is waiting: its rows, buffers and WAL are those of one row lock.

### Per event, against S3 without the queue and S2

| Per event | S3 harsh 400/s (S3Pa) | S3 at 300/s (S3Pd) | S2 400/s (S2Pa) |
|---|---|---|---|
| Writers waiting on the hot row (mean of the 50 ms samples) | **29.3** (Lock:transactionid 12.2, Lock:tuple 10.1, LWLock:LockManager 6.5) | 0.19 | 0.04 |
| PostgreSQL CPU, ms (`/proc`) | **8.42** (211% of a core: user 84, system 127) | 2.13 (64%: user 40, system 23) | 3.03 (118%: user 72, system 46) |
| How it spreads over the client backends | 32 of 35 at 5.9 to 6.9% each | two at 18.5%, the others under 5.3% | two at 18.5 and 21.2%, the others under 6.8% |
| Execution of every statement but the row lock, µs | 1045 | 399 | 674 |
| of which: claims (calls, mean ms) | 619 (1.08, 0.57) | 165 (1.34, 0.12) | 329 (1.72, 0.19) |
| `INSERT INTO tandem_outbox` | 178 | 95 | 145 |
| mark DONE | 99 | 75 | 117 |
| the generator's `UPDATE`, monitoring, transaction control | 149 | 63 | 83 |
| Claim buffers | 383 | 44 | 61 |
| `idx_tandem_outbox_aggregate`: entries read per scan | 141.5 | 4.3 | 5.3 |
| WAL bytes, all statements | 3565 | 3458 | 3532 |
| Heap tuples written to `tandem_outbox` (HOT among the updates) | 3 (0 of 30232) | 3 (0 of 142730) | 3 (0 of 94716) |
| Background processes (walwriter, checkpointer, bgwriter, autovacuum) | under 1% of a core | under 1% | under 1% |

- **The queue is the CPU.** Statements execute in 1.05 ms per event in S3Pa; PostgreSQL spends 8.4. The rest is in
  the backends waiting on the hot row, evenly (each of 32 connections uses 6 to 7 percent of a core, most of it
  system time), with 6.5 of them on average waiting for the lock manager's partition lock itself: each commit on the
  row hands the row lock to the next waiter, the waiters re-queue on the row's newest version, and every move goes
  through the lock manager. Without the queue (S3Pd), PostgreSQL uses 2.1 ms per event, less than S2's 3.0.
- **The relay's statements cost less on a hot aggregate than in S2, unless the queue holds snapshots.** At 300/s the
  run claim takes 165 µs per event (S2: 329), because one claim returns a run of rows. At 400/s it takes 619, with 383
  buffers per event and 141 index entries read per scan of `idx_tandem_outbox_aggregate`: each waiting
  `SELECT ... FOR UPDATE` holds the snapshot it started with (mean wait 104 ms, p99 near 0.7 s), so the entries of
  rows marked DONE since then cannot be marked dead or vacuumed, and the claim's probes step over them (autovacuum
  reports 820 to 871 dead rows "not yet removable" in S3Pa, 2 to 9 in S3Pd and S2Pa). S3Pb shows both states in one
  run: while its warm-up queue lasted, 243 to 484 buffers and 0.56 to 0.65 ms per claim; once it drained, 44 to 52
  buffers and 0.14 to 0.21 ms.
- **Statement for statement, nothing else differs.** The `INSERT` writes the same 16 buffers and 1.75 to 1.79 KB of
  WAL in every run; mark DONE is the same; WAL per event is 3.5 KB in S2 and S3 alike. Every status change of a row is
  a non-HOT update (`status` is in the predicates of the partial indexes and `locked_until` is a key of
  `idx_tandem_outbox_inflight`), so each event writes three heap tuples and 14 index entries (the INSERT 6, the claim 5,
  mark DONE 3); that is the same per event in S2.
- **Autovacuum and checkpoints are not where the time goes**: one autovacuum pass on `tandem_outbox` per minute, 0.03
  to 0.08 s of CPU each, and no checkpoint inside any measured window.

### The 50 ms write

The write is lock waiting, on the harness's row. Its `SELECT ... FOR UPDATE` waits 104 ms on average (99 percent of
all statement time); Tandem's statement in the same transaction executes in 0.18 ms. In this harness Tandem does
nothing to assign `seq` or to serialise writers: `seq` is the generator's `version + 1`, read under its own row lock,
and the message is not a `lockedWrite()`, so no advisory lock is taken (HLD 4.2 leaves the serialisation to the
application, which here is the generator).

What decides whether the queue forms is how long a hot write holds the row. `writer-phases.py` follows the writers
through the 50 ms samples (by Little's law, backends in a phase over commits per second is the time per write):

| Run | Writes/s | Waiting for the row | Row held: client to send the UPDATE | UPDATE | client to send the INSERT | INSERT | client to send the COMMIT | COMMIT | Row held in all (ms) |
|---|---|---|---|---|---|---|---|---|---|
| S3Pb (300/s) | 300 | 0.83 | 0.07 | 0.01 | 0.35 | 0.34 | 1.65 | 0.63 | 3.05 |
| S3Pd (300/s) | 300 | 0.71 | 0.25 | 0.10 | 0.61 | 0.33 | 1.38 | 0.68 | 3.35 |
| S2Pa | 400 | 0.11 | 0.42 | 0.08 | 0.63 | 0.32 | 1.02 | 1.07 | 3.53 |
| S3Pa (400/s) | 281 | 104.6 | 0.62 | 0.12 | 0.81 | 0.28 | 0.84 | 2.22 | 4.89 |
| S3Pm (400/s, switches off) | 361 | 66.6 | 0.55 | 0.07 | 0.53 | 0.20 | 0.55 | 1.29 | 3.20 |
| S3Pe (400/s, quiet host) | 302 | 97.0 | 0.54 | 0.10 | 0.79 | 0.33 | 0.80 | 2.01 | 4.57 |
| S3Pf (300/s, quiet host, the queue's first 5 s included) | 298 | 8.90 | 0.75 | 0.31 | 1.68 | 0.16 | 0.24 | 0.39 | 3.53 |

The samples are 50 ms apart and a write takes a few ms, so the split between neighbouring phases is rough; the totals
are not. Without a queue a write holds the row about 3.1 to 3.4 ms, two thirds of it waiting for the client's next
statement (three round trips to the harness JVM, 2.1 to 2.3 ms in all), 0.6 to 0.7 ms in `COMMIT` and about 0.4 ms
in statements. At 400/s, 320 writes/s go to the hot row: 3.1 ms each is the whole second, so the queue that forms in
the warm-up of every run never drains. In the queue a write holds the row longer (its `COMMIT` takes 1.3 to 2.2 ms:
releasing a row lock with 20 to 30 waiters, and more WAL waits), so the row admits 225 to 290 hot writes/s, below what
is asked, and the state is stable. At 300/s (240 hot writes/s) the warm-up queue drains within a few seconds and does
not come back (S3Pb, and S3Pd over 240 s). The switches change neither: with them off (S3Pm) the writers queue the
same way (23 waiting, 236 percent of a core over the load, 6.5 ms of CPU per write against S3Pa's 7.5).

`step8-explain/` reproduces the mechanism without the relay or the JVM: pgbench runs the generator's transaction
(`writer.sql`: 80 percent on one row, Tandem's INSERT with a 1 KB payload) inside a PostgreSQL 17 container, so a round
trip costs almost nothing:

| pgbench clients, as fast as they go | 1 | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|
| Transactions/s | 983 | 1198 | 1032 | 754 | 768 |
| Server CPU, % of a core | 45 | 85 | 116 | 162 | 244 |
| CPU per transaction (ms) | 0.46 | 0.71 | 1.12 | 2.14 | 3.17 |
| Backends waiting on the row | 0 | 2.2 | 6.1 | 14.1 | 29.3 (13.1 of them on LWLock:LockManager) |

With 32 clients at a fixed rate: 700/s gives 694 transactions/s at 0.77 ms of CPU each with 1.1 waiters; 900/s gives
878 at 1.74 ms with 23; 1000/s collapses to 772 at 3.17 ms with 30. The same transaction without the INSERT
(`writer-noinsert.sql`) collapses the same way (32 clients: 976/s, 2.70 ms of CPU each, 263 percent of a core).
So the CPU per transaction grows with the depth of the queue, whatever the statements, and a row asked for more than
its queued capacity stays queued.

**Tandem's share of the hold.** One client, no contention: the transaction takes 1.03 ms with Tandem's INSERT, 0.99 ms
with the same row in a table whose only index is the primary key (`writer-lean.sql`), 0.83 ms with no INSERT at all.
Tandem's six index insertions therefore cost about 0.04 ms per write; the INSERT itself, with its round trip, 0.15 to
0.2 ms, which any outbox row of this size costs. In the harness the INSERT executes in 0.10 ms without the queue. Its
WAL (1.75 KB, the 1 KB payload included) lengthens every `COMMIT` that flushes it, and so do the relay's own commits,
which share the WAL flush (about one relay transaction per event in S3, 1.7 in S2): how much of the 0.6 to 0.7 ms
`COMMIT` that is was not measured.

### Does it grow with the hot aggregate's history?

No, within the runs measured. Over S3Pd's 240 s (300/s, no queue) `tandem_outbox` grows from 14 to 124 MB and its
unique `(aggregate_id, seq)` index from 0.6 to 6.7 MB (rows DONE are never deleted with the harness's 14 day
retention), and per event nothing rises:

| S3Pd, 30 s slices | 0 | 28 | 62 | 90 | 118 | 152 | 181 | 209 |
|---|---|---|---|---|---|---|---|---|
| PostgreSQL CPU, ms per event | 2.31 | 2.00 | 1.93 | 1.88 | 2.31 | 2.54 | 2.13 | 2.00 |
| INSERT µs per event | 107 | 93 | 92 | 93 | 90 | 94 | 92 | 95 |
| Claims µs per event | 198 | 177 | 155 | 157 | 148 | 156 | 167 | 168 |
| Mark DONE µs per event | 78 | 74 | 75 | 75 | 73 | 76 | 76 | 77 |
| Claim buffers per event | 51.5 | 48.7 | 35.9 | 40.4 | 35.9 | 42.7 | 46.8 | 49.7 |

The two higher CPU slices are the ones whose writers waited longer on the row (0.8 and 2.7 ms per write against 0.2 to
0.7). `idx_tandem_outbox_aggregate`, the index the claim's probes read, stays at 0.41 MB: autovacuum takes the DONE rows
out of it once a minute. In S3Pa it grows from 0.47 to 1.67 MB in 54 s, because nothing behind the queue's horizon
can be removed; that, not the history, is the claim's extra cost there. S3Pa's per slice CPU (9.0, 7.8, 6.5, 7.5,
7.5, 7.9 ms per event) shows no trend either.

### What could reduce it

Ranked by the CPU they would save in S3 harsh at 400/s, from S3Pa's 8.4 ms per event (instrumented).

| # | Change | Expected gain | What it changes | Risk | Whose |
|---|---|---|---|---|---|
| 1 | Keep the generator's writers from queuing in PostgreSQL on one row: serialise the writes of one aggregate in the JVM (a lock or a semaphore per aggregate taken before the connection), or bound the writers of one aggregate | about 6.3 ms per event, three quarters of the CPU (S3Pa 8.4 against S3Pd 2.1), the claim's 0.45 ms of held snapshots with it, and the 50 ms write turns into a queue in the JVM | the harness's generator, for every arm | the scenario changes for every system it compares; a hot row near its capacity still queues, in the JVM | benchmark |
| 2 | Shorten the generator's locked section by one round trip: `UPDATE bench_aggregate SET version = version + 1 ... RETURNING version` instead of `SELECT ... FOR UPDATE` then `UPDATE` | the hold falls from 3.1 to 3.4 ms by about one round trip (0.6 to 0.8 ms in this harness), which brings 320 hot writes/s from about 100 to about 80 percent of the row's time, so the queue likely never forms and gain 1 follows (inferred; offline the queued capacity rises from 768 to 917 transactions/s, `writer-returning.sql`) | the harness's generator, for every arm | none to the scenario's meaning: the same row is locked and bumped | benchmark |
| 3 | Find what the harness JVM does between the INSERT's result and the COMMIT (1.0 to 1.65 ms of the hold without the queue, the largest gap) | up to about 1 ms of a 3.1 to 3.4 ms hold, if it is client work rather than the network (not measured) | a profile of the harness JVM first; if it is Tandem's write path, the insert's code | none to measure | unknown |
| 4 | Make `idx_tandem_outbox_correlation` partial (`WHERE correlation_id IS NOT NULL`): today every row version writes a NULL entry, 3 of the 14 index entries per event | under 0.04 ms per write (all six of the INSERT's index insertions cost about 0.04 ms offline) and a few percent of the WAL; in CPU per event 1 to 2 percent at most (inferred) | **schema change**; the MySQL baseline cannot have a partial index | low | Tandem |
| 5 | Keep the run claim's probes off the entries of rows already DONE (a probe that cannot step over them, or a chain index that loses its entries without an update) | about 0.45 ms per event, only while something holds a snapshot open; none without the queue, where the hot claim already costs less than S2's | the claim query; the second option is a **schema change** | medium: the probes were rewritten twice in step 6 for the planner | Tandem |
| 6 | Fewer index entries per status change: today every claim and mark DONE is a non-HOT update writing a full set of index entries (14 per event, 3.5 KB of WAL) | not measured; it is the same per event in S2 and S3, so it is not what the hot aggregate adds | **schema change** (status and lease out of the indexed columns, or another table) | high | Tandem |
| 7 | Autovacuum settings, cleanup cadence, checkpoints | none measurable: autovacuum is under 1 percent of a core and cannot remove what the queue's snapshots still see; cleanup does not run in the harness; no checkpoint falls in a window | | | |

**What remains unknown.** Why another system's write takes 2.4 ms at p50 in the same scenario where Tandem's takes 2.7
to 2.8 without a queue: the parts measured for Tandem leave about 0.1 ms to its INSERT's execution and 0.04 ms to its
indexes, and the commit's share of the relay's WAL was not separated; the client side was not profiled. Whether the
hot row's queued capacity (225 to 290 writes/s) would hold with fewer connections was not tried (the harness's
`--connections` sizes the relay's pool too).

## The generator's row lock in one statement (step 9)

Remedy 2 of step 8, applied to the benchmark harness's generator: its write transaction locks and bumps the aggregate
row with one statement, `UPDATE bench_aggregate SET version = version + 1 WHERE aggregate_id = ? RETURNING version`,
the returned version being `seq`, instead of `SELECT ... FOR UPDATE` then `UPDATE`. Same row lock until the commit,
same version and `seq`, one client round trip less while the row is held. The harness takes it as an opt-in system
property, `-Dbench.generator.updateReturning=true` (off by default), passed in `JAVA_TOOL_OPTIONS` like the spike's
switches. Tandem's code is unchanged. Arm C (the six switches of step 7) throughout, 2026-11-16 06:36 to 07:14, one
session (`run-step9.sh`):

- **A**: S3 harsh at 400/s, 60 s, `run-one.sh`, old and new generator in the order old new new old (S3Oa, S3Na, S3Nb,
  S3Ob).
- **B**: one `run-diag8.sh` run of the same scenario with the new generator (S3Qa); `GEN_PROPS` passes the property.
- **D**: S2 at 400/s, 120 s, `run-one.sh`, old then new (S2Oa, S2Na).

Between B and D the same session ran a comparison at equal load outside this repository, which used the same build
and the same generator.

**Host noise.** macOS's `knowledgeconstructiond` was stopped before the session and never rose above 5 percent of a
core during it (`runs/step9-host-noise.txt`, sampled every 10 s, is empty). `XprotectService`, the macOS malware
scanner, showed 72 percent (`ps`'s decaying average) in the check before S3Oa, likely scanning the rebuilt harness
classes; it may have run during the first seconds of S3Oa. Every other check shows only Docker's VM and the Claude
app (`runs/progress.txt`).

### The queue

| Run | Generator | Writer commits/s (of 400) | Write p50 / p99 (ms) | Warm-up queue drained | Hot p50 / p99 (ms) | Others p50 / p99 (ms) | Hot rows delivered/s during the load |
|---|---|---|---|---|---|---|---|
| S3Oa | old | 324 | 45.6 / 564 | never | 10 / 24 | 19.5 / 110 | 257 |
| S3Na | new | 391 | 2.5 / 313 | 15 s into the window | 7 / 28 | 18.3 / 106 | 312 |
| S3Nb | new | 391 | 2.5 / 308 | 16 s into the window | 7 / 25 | 18.7 / 108 | 314 |
| S3Ob | old | 331 | 45.5 / 555 | never | 9 / 23 | 18.6 / 111 | 264 |
| S3Qa (samplers) | new | 377 | 3.7 / 386 | 19 s into the window, back at 50 s | 10 / 35 | 19.5 / 109 | 301 |

Commits per second are the mean over the measured window, the drained part and the queued part together. Nothing was
left queued when the load stopped in any run; duplicates, loss and ordering violations 0 in every run.

- **With the new generator the writers' queue still forms in the warm-up, and then drains.** In every run its write
  p50 is mostly 30 to 70 ms through the 20 s warm-up and the first 15 to 19 s of the window, as with the old generator; then
  it falls to 2 to 3 ms within a second and the writer commits 400/s. With the old generator the queue never drains
  (S3Oa and S3Ob climb from about 270 to about 360 commits/s over the window and stay at 30 to 50 ms p50).
- **The drained state is not stable either.** Once drained, S3Na and S3Nb stay drained to the end. S3Qa, whose
  samplers cost PostgreSQL about 15 percent of a core (step 8), queues again 50 s into its window, at the same depth
  as before. A hot row busy about 71 percent of the time (below) can be tipped back by a burst.
- The p99 of the write (300 ms and more) is mostly the warm-up queue's tail, carried into the window. In the drained
  part the median of the per second write p99 is 6 to 7 ms, with 7 to 10 seconds of 43 above 20 ms (up to 233 ms):
  short bursts of queuing that cleared by themselves.

### Where PostgreSQL's time goes now (S3Qa)

S3Qa cut at the queue's edges (`slices9.py`, `writer-phases9.py`, which follow a write of either generator; the
spans snap to the 2 and 5 s samplers):

| S3Qa, span of the window | Writes/s | Writers waiting for the row | Row held per write (ms) | PostgreSQL CPU ms/event (`/proc`) | Claim buffers per event | `idx_tandem_outbox_aggregate` entries per scan |
|---|---|---|---|---|---|---|
| 0 to 20 s, queued | 362 | 24.3 | 5.05 | 6.00 | 209 | 70.9 |
| 20 to 50 s, drained | 399 | 1.6 | **2.23** | **2.17** | 107 | 14.4 |
| 50 to 60 s, queued again | 344 | 22.6 | 5.54 | 6.68 | 302 | 63.0 |
| Whole window | 377 | 13.4 (`Lock:transactionid` 8.0, `LWLock:LockManager` 5.2) | 3.71 | 4.15 | 154 | 36.5 |
| Step 8: S3Pa, old generator, queued throughout | 281 | 29.3 | 4.89 | 8.42 | 383 | 141.5 |
| Step 8: S3Pd, old generator, 300/s, no queue | 300 | 0.2 | 3.35 | 2.13 | 44 | 4.3 |
| Step 8: S2Pa, old generator | 400 | 0.04 | 3.53 | 3.03 | 61 | 5.3 |

- **A write holds the row 2.23 ms without a queue, against 3.35 to 3.53 ms with the old generator**: 1.1 to 1.3 ms
  shorter, more than the one round trip expected (0.6 to 0.8 ms). The samples are 50 ms apart, so the split between
  phases is rough; the total is not. At 320 hot writes/s that is 71 percent of the row's time, against more than
  100 percent before, which is why a queue can now drain and why one can still form.
- **PostgreSQL CPU per event**: 2.17 ms over the drained span, as S3 at 300/s without a queue (2.13) and below S2
  (3.03); 6.0 to 6.7 ms whenever the queue is there, so the whole window reads 4.15, against S3Pa's 8.42. Without
  the step 8 samplers (`docker stats`, below), S3Na and S3Nb use 1.96 to 2.14 ms per event after the queue drained.
- **The relay's claim** reads 14.4 index entries per scan and 107 buffers per event in the drained span, against 141.5
  and 383 in S3Pa, but still above S3Pd's 4.3 and 44. The queued spans are where the cost is (63 to 71 entries, 209 to
  302 buffers), as in step 8: the waiting writers' snapshots keep DONE rows' entries from being removed. Why the drained
  span stays above S3Pd was not determined; the entries left behind by the warm-up queue, removed only at the next
  autovacuum (one in the window), would explain it (inferred).
- In the whole window the generator's `UPDATE ... RETURNING` holds 98 percent of statement execution time (mean 32 ms,
  the waiting), Tandem's `INSERT` 0.15 ms, the claim 0.33 ms per call, mark DONE 0.19 ms.

### CPU and memory

From `<label>_resources.csv` (`docker stats`), over the measured window and the drain, as in step 6. **The harness
JVM holds the relay and the load generator together**, so it pays more when the writer commits more.

| Run | Window (s), events | JVM CPU %, ms/event, mem mean / max (MB) | PostgreSQL CPU %, ms/event, mem mean / max | Kafka CPU %, ms/event, mem mean / max | Total CPU ms/event |
|---|---|---|---|---|---|
| S3Oa (old) | 59, 19097 | 71, 2.19, 224 / 225 | 251, 7.74, 260 / 331 | 79, 2.45, 596 / 714 | 12.38 |
| S3Na (new) | 60, 23482 | 68, 1.73, 227 / 231 | 128, 3.26, 219 / 249 | 83, 2.11, 785 / 990 | 7.10 |
| S3Nb (new) | 59, 23101 | 66, 1.69, 225 / 231 | 122, 3.11, 218 / 246 | 71, 1.81, 637 / 776 | 6.61 |
| S3Ob (old) | 59, 19551 | 66, 2.01, 225 / 229 | 247, 7.47, 219 / 258 | 75, 2.26, 520 / 600 | 11.74 |
| S3Qa (new, samplers) | 59, 22294 | 76, 2.00, 219 / 222 | 185, 4.90, 220 / 257 | 86, 2.29, 565 / 647 | 9.19 |

The same, from 2 s after the new generator's queue drained to the end of the window (old generator runs over the
same span, still queued):

| Run, span | Events/s received | JVM CPU %, ms/event | PostgreSQL CPU %, ms/event | Kafka CPU %, ms/event | Total ms/event |
|---|---|---|---|---|---|
| S3Na, 17 to 58 s | 400 | 46, 1.16 | 86, 2.14 | 54, 1.35 | 4.65 |
| S3Nb, 18 to 58 s | 400 | 45, 1.12 | 78, 1.96 | 50, 1.24 | 4.32 |
| S3Oa, 17 to 58 s | 336 | 53, 1.59 | 252, 7.51 | 57, 1.71 | 10.80 |
| S3Ob, 18 to 58 s | 343 | 47, 1.38 | 250, 7.30 | 57, 1.65 | 10.33 |

### S2: no change

| Run | Generator | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Claims, commits per event | JVM CPU %, ms/event, mem mean / max | PostgreSQL CPU %, ms/event, mem mean / max | Kafka CPU %, ms/event, mem mean / max |
|---|---|---|---|---|---|---|---|
| S2Oa | old | 400, 2.7 / 7.5 | 10.0 / 32.5 / 52.7 | 1.80, 2.80 | 45, 1.11, 232 / 237 | 93, 2.33, 201 / 252 | 49, 1.22, 744 / 759 |
| S2Na | new | 399, 2.5 / 19.3 | 10.3 / 33.1 / 53.8 | 1.76, 2.77 | 47, 1.17, 228 / 231 | 97, 2.42, 213 / 329 | 48, 1.21, 630 / 932 |

One run each; both match step 7's arm C (S2Ta, S2Tb: p50 10.2 to 10.4 ms, p99 51.7 to 54.1). S2 spreads its writes
over many aggregates, so no row queues with either generator; the higher write p99 of S2Na is one run and was not
looked into.

### What it means for Tandem

- The writers' queue of step 8 is the generator's: with one round trip less in its locked section, the writer
  commits the 400/s asked once the warm-up queue drains, and Tandem dev then delivers all of it (312 to 314 hot rows/s
  during the load against 257 to 264) with a hot p50 / p99 of 7 / 25 to 28 ms and the other aggregates at 18 to
  19 / 106 to 108 ms, about what it gives with the old generator at a lower load.
- In steady state without the queue, S3 harsh costs PostgreSQL about 2 ms per event and the whole stack 4.3 to
  4.7 ms, against 7.3 to 7.5 and 10.3 to 10.8 with the queue.
- The warm-up still builds the queue, and it takes 15 to 19 s of the window to drain: S3's headline numbers over the
  window still mix the two states. A scenario that wants the drained state alone would need a longer warm-up; that
  was not tried.

## A snapshot held open while the relay claims (step 10)

Step 8 saw the claim read 141 entries per scan of `idx_tandem_outbox_aggregate` while the harness's queued writers held
snapshots for 0.1 to 0.7 s. Step 10 holds one snapshot deliberately, from another session, for a known span of a run:
a `REPEATABLE READ` transaction (`BEGIN`, `SELECT count(*) FROM bench_aggregate`, `SELECT pg_sleep(N)`, `COMMIT`) from
30 s into a 120 s measured window, for 45 s (or 20 s), as a long transaction, a reporting query or `pg_dump` would.
Every run is a `run-diag8.sh` run (the step 8 samplers) with the generator on `UPDATE ... RETURNING` (step 9), at rates
where its writers do not queue: the other backends' oldest snapshot stays at or under 115 ms in every span of every run
(`<label>_queue.tsv`), so the held one is the only old snapshot. `hold10.sh` holds it and reads the queue every second;
its `pg_stat_activity` readings show the held session's `backend_xmin` set and unchanged for the whole span, and its
snapshot age climbing to 44.9 s (19.9 s). `run-step10.sh`, 2026-11-16 07:24 to 08:02, one session.

| Label | Build, scenario | Rate (events/s), hot share | Snapshot held |
|---|---|---|---|
| S3Ya | arm C, S3 | 300, 240 hot | none (control) |
| S3Yb | arm C, S3 | 300, 240 hot | 45 s |
| S3Ye | arm C, S3, plus `EXPLAIN` by hand (below) | 300, 240 hot | 45 s |
| S3Yc | arm C, S3 | 300, 240 hot | 20 s |
| S3Mp | main, S3 | 100, 80 hot | none: main's rate probe |
| S3Mq | main, S3 | 50, 40 hot | none: main's rate probe |
| S3Ma | main, S3 | 50, 40 hot | none (control) |
| S3Mb | main, S3 | 50, 40 hot | 45 s |
| S3Yd | arm C, S3 | 50, 40 hot | 45 s |
| S2Yb | arm C, S2 | 400 over all aggregates | none (control) |
| S2Ya | arm C, S2 | 400 | 45 s |
| S2Yc | arm C, S2 | 400 | 20 s |

Main is `~/Workspaces/tandem-baseline` (9bfc92d) run through `run-diag8.sh`'s new `TANDEM_TREE`; its claim
(`CLAIM_SQL`, the `NOT EXISTS` head gate, the same text as this tree's) takes one row per aggregate per claim and has
no adaptive fallback. **Main does not sustain 80 hot events/s in this harness even without a snapshot**: at 100/s
(S3Mp) it delivers 27 hot events/s over the first 30 s of the window and 9 to 10 per second after that, while the hot
queue grows to 8500 rows; 5772 rows are still queued at the 300 s drain timeout. At 50/s (S3Mq, S3Ma) it keeps up
(hot queue 1 to 6 rows, oldest unfinished row under 120 ms). The rate between 50 and 100/s was not searched; 50/s is
the rate of the like-for-like comparison.

Duplicates, loss and ordering violations: 0 in every run (S3Mp's 5772 "lost" are the rows still queued at its drain
timeout). Every queue emptied within 0.1 s of the load's end except S3Mp's.

**Host noise.** `knowledgeconstructiond` never appeared. The checks before S3Ya (the Claude app at 127 percent of a
core, `XprotectService` at 67), S3Mp (`XprotectService` 62) and S3Ma (the Claude app at 203) found a busy host; every
other check found only Docker's VM, Docker and the Claude apps under 45 percent. S3Ya's and S3Ma's figures match the
held runs' clean spans and S3Mq, so neither was repeated. In every run, held or not, the first 30 s of the window cost
the JVM and Kafka about twice the CPU of the rest (S3 at 300/s: JVM 49 to 57 percent against 28 to 33, Kafka 59 to 74
against 32 to 39), so spans are compared with the same span of the control run, not with each other.

### The claim against the snapshot's age

The hot worker's claim, from the spike's cycle timing (median over the hot rows marked DONE in each 5 s of the hold;
not available on main), and the mean of all claims from `pg_stat_statements` (5 s readings):

| Snapshot age (s) | 0 (before) | 0 to 5 | 5 to 10 | 10 to 15 | 15 to 20 | 20 to 25 | 25 to 30 | 30 to 35 | 35 to 40 | 40 to 45 | Slope (ms per s of age), r |
|---|---|---|---|---|---|---|---|---|---|---|---|
| C 300/s, hot worker's claim ms, S3Yb | 1.66 | 2.75 | 4.43 | 6.34 | 8.42 | 11.47 | 15.80 | 18.47 | 19.87 | 21.46 | **0.51**, 0.992 |
| C 300/s, S3Ye | 1.62 | 2.49 | 4.37 | 7.02 | 8.38 | 12.20 | 14.64 | 17.00 | 19.48 | 21.27 | **0.49**, 0.998 |
| C 300/s, S3Yc (held 20 s) | 1.60 | 2.44 | 4.53 | 6.55 | 8.64 | | | | | | **0.41**, 1.000 |
| C 50/s, S3Yd | 1.87 | 1.99 | 2.33 | 2.68 | 2.92 | 3.31 | 3.52 | 3.90 | 4.21 | 4.48 | **0.062**, 0.999 |

| Snapshot age at the reading (s) | 2 | 7 | 13 | 18 | 24 | 30 | 35 | 41 | 45 |
|---|---|---|---|---|---|---|---|---|---|
| Main 50/s (S3Mb), all claims, ms per call | 0.086 | 0.244 | 0.444 | 0.596 | 0.738 | 0.922 | 1.116 | 2.631 | 6.420 |
| C 50/s (S3Yd), ms per call | 0.098 | 0.248 | 0.440 | 0.585 | 0.763 | 0.966 | 1.118 | 1.311 | 0.865 |
| Main 50/s, claim buffers per event | 71 | 839 | 1539 | 2425 | 2561 | 3473 | 5277 | 17221 | 103936 |
| C 50/s, claim buffers per event | 143 | 672 | 1662 | 1919 | 3334 | 3783 | 5184 | 5028 | 3980 |
| Main 50/s, `idx_tandem_outbox_aggregate` entries per scan | 14 | 361 | 754 | 1144 | 1498 | 1870 | 2294 | 3009 | 855 |
| C 50/s, entries per scan | 31 | 240 | 521 | 756 | 1009 | 1231 | 1457 | 1741 | 1268 |

(S3Mb's readings fall 1 s earlier in the hold than S3Yd's; the last column of each spans the release.)

| Snapshot age at the reading (s) | 4 | 10 | 16 | 22 | 28 | 34 | 40 | 45 |
|---|---|---|---|---|---|---|---|---|
| C 300/s (S3Yb), all claims, ms per call | 0.394 | 1.274 | 1.801 | 2.724 | 5.331 | 7.231 | 8.494 | 10.045 |
| C 300/s (S3Ye), ms per call | 0.383 | 1.244 | 1.955 | 2.497 | 2.885 | 3.568 | 4.069 | 4.630 |
| S2 400/s (S2Ya), ms per call | 0.733 | 4.274 | 10.162 | 18.757 | 33.106 | 41.953 | 50.767 | 32.403 |
| S2 400/s (S2Yc, held 20 s), ms per call | 0.792 | 4.701 | 11.443 | 8.039 (release) | | | | |
| S2Ya, claim µs per event | 1418 | 5615 | 10200 | 13685 | 16311 | 17091 | 17683 | 15129 |
| S2Ya, share of claims on the per-aggregate claim | 0.23 | 0.59 | 0.63 | 0.64 | 0.62 | 0.63 | 0.61 | 0.71 |

- **On a hot aggregate the cost is linear in the snapshot's age, and proportional to the hot rate**: the hot worker's
  claim grows by 0.41 to 0.51 ms per second of age at 240 hot events/s and 0.062 ms at 40, about 1.6 to 2.1 µs per hot
  event written since the snapshot was taken; at 45 s it takes 21 ms where it takes 1.6 ms clean. Main's claim and the
  run claim grow alike at equal hot rate as long as there is no backlog: both means rise 0.030 to 0.031 ms per second
  of age (r 0.999) from 0.07 to 1.12 ms in the first 35 s.
- **What not yet removable means here**: autovacuum's pass inside the hold reports 2030 to 2113 dead tuples not yet
  removable at 50/s, 12173 to 12261 at 300/s and 16554 at 400/s, about 21 s into the hold: twice the rows written since
  the snapshot (each row leaves its PENDING and its IN_FLIGHT version), 2 × events/s × age.
- **Across workers the mean is not stable between runs**: S3Yb's and S3Ye's hot workers match to 5 percent, but S3Yb's
  mean claim reaches 10 ms against S3Ye's 4.6, because S3Yb's other workers' id-ordered claims cost 5.3 ms per call over
  the second half of the hold against 1.8. Which of the workers paid more, and why, was not determined.
- **Without a hot aggregate it is worse, and not linear**: in S2 the mean claim reaches 10 ms at 16 s of age and 51 ms
  at 40 s; per event it climbs to about 17 ms and levels off as each claim takes more rows (0.81 claims per event
  against 1.74). S2Yc repeats S2Ya's first 16 s within 10 percent.

### Before, during and after

Per span of the window (`analyse10.py`; full tables, the 5 s series and the autovacuum passes in
`runs/<label>_analyse10.txt`). Hot and others are the hot aggregate and every other aggregate; their deliveries and
queues come from `<label>_queue.tsv` (rows PENDING or IN_FLIGHT, every second), the mean latency from Little's law
(mean queue over deliveries per second), and the oldest unfinished row is the age of the oldest of them, which bounds
the worst delivery latency of the span. The harness's own per second latency mixes hot and others.

| S3 at 300/s, arm C | S3Ya control, 30 to 75 s | S3Yb held 45 s | S3Ye held 45 s | S3Yc held 20 s | S3Yb after | S3Ye after |
|---|---|---|---|---|---|---|
| Events/s received, hot delivered/s | 299, 239 | 297, 239 | 298, 240 | 296, 241 | 303, 239 | 302, 241 |
| Hot queue mean / max, oldest (ms) | 3 / 7, 32 | 13 / 27, 153 | 12 / 35, 174 | 5 / 14, 69 | 3 / 6, 37 | 3 / 7, 60 |
| Hot mean latency, Little (ms) | 10.8 | **53.4** | **51.2** | 22.7 | 11.5 | 10.6 |
| Others: mean latency (ms), oldest (ms) | 32.7, 117 | 39.3, 194 | 38.0, 127 | 44.7, 146 | 37.2, 114 | 29.5, 107 |
| All events, per second: p50 median, p99 median / max (ms) | 6.6, 90 / 157 | 28.6, 96 / 126 | 27.8, 93 / 123 | 12.8, 99 / 123 | 6.7, 90 / 108 | 6.4, 91 / 105 |
| Claims per event, ms per call, µs per event | 1.35, 0.113, 152 | 1.00, 4.105, 4122 | 1.00, 2.483, 2483 | 1.12, 1.808, 2024 | 1.32, 0.343, 451 | 1.34, 0.345, 461 |
| Claim buffers per event | 37 | 5756 | 3364 | 2723 | 328 | 308 |
| `idx_tandem_outbox_aggregate` entries per scan | 3.5 | 2325 | 1971 | 1099 | 95 | 73 |
| PostgreSQL CPU ms per event (`/proc`) | 1.77 | 6.02 | 4.52 | 4.02 | 1.97 | 2.13 |

| 50/s (40 hot) | S3Ma main control, 30 to 75 s | S3Mb main held | S3Yd C held | S3Mb after | S3Yd after |
|---|---|---|---|---|---|
| Events/s received, hot delivered/s | 50, 41 | 46, **36** | 50, 40 | 54, 44 | 50, 40 |
| Hot queue mean / max, oldest (ms) | 2 / 6, 113 | 13 / **170**, **4219** | 0 / 2, 42 | 86 / 173, 4337 | 0 / 2, 41 |
| Hot mean latency, Little (ms) | 51.1 | 356 | 11.9 | **1948** | 10.8 |
| Others: mean latency (ms), oldest (ms) | 36.3, 116 | 57.5, 158 | 38.1, 78 | 39.0, 98 | 56.6, 104 |
| All events, per second: p50 median, p99 median / max (ms) | 28.3, 103 / 139 | 27.5, 110 / 4129 | 13.9, 104 / 124 | 2595, 2679 / 4403 | 12.3, 110 / 127 |
| Claims per event, ms per call, µs per event | 3.52, 0.069, 242 | 3.68, 1.445, 5319 | 3.85, 0.706, 2716 | 3.35, 1.096, 3670 | 3.82, 0.088, 337 |
| Claim buffers per event | 34 | 10288 | 2858 | 3336 | 77 |
| `idx_tandem_outbox_aggregate` entries per scan | 2.0 | 1012 | 906 | 1.0 | 1.4 |
| PostgreSQL CPU ms per event (`/proc`) | 3.67 | 8.29 | 6.64 | 7.10 | 4.42 |

| S2 at 400/s, arm C | S2Yb control, 30 to 75 s | S2Ya held 45 s | S2Yc held 20 s | S2Ya after | S2Yc after |
|---|---|---|---|---|---|
| Events/s received | 400 | 396 | 393 | 403 | 402 |
| Queue mean / max, oldest (ms) | 6 / 10, 57 | **49 / 100, 432** | 19 / 37, 210 | 7 / 15, 104 | 6 / 11, 87 |
| Mean latency, Little (ms) | 14.4 | **123.3** | 46.5 | 17.8 | 14.6 |
| Per second: p50 median, p99 median / max (ms) | 10.0, 49 / 80 | 63.3, 140 / 245 | 29.2, 74 / 147 | 10.4, 51 / 172 | 10.4, 52 / 94 |
| Claims per event, ms per call, µs per event | 1.77, 0.130, 230 | 0.81, 15.205, 12370 | 1.23, 5.423, 6675 | 1.75, 0.408, 712 | 1.75, 0.173, 304 |
| Claim buffers per event | 50 | 10286 | 5116 | 266 | 80 |
| `idx_tandem_outbox_aggregate` entries per scan | 4.9 | 717 | 726 | 6.9 | 4.2 |
| Share of claims per aggregate | 0.05 | 0.53 | 0.44 | 0.09 | 0.07 |
| PostgreSQL CPU ms per event (`/proc`) | 2.12 | **14.53** | 9.70 | 2.75 | 2.48 |

- **Arm C, hot aggregate at 240 events/s: no backlog, no lost throughput, a slower hot aggregate.** The hot aggregate
  is delivered at the rate it is written throughout; its queue rises to 27 to 35 rows and its oldest unfinished row to
  150 to 175 ms, its mean latency from 10 to 51 to 53 ms over the 45 s span (23 ms over 20 s), and the whole-window hot
  p99 from 18 ms (S3Ya) to 70 and 74 ms. The other aggregates do not move beyond their spread. The hot aggregate is
  slowed by its own claim: one serial cycle per run of rows, and the claim in it grows from 1.6 to 21 ms.
- **At equal hot rate (40/s) main forms a backlog and C does not.** Up to about 35 s of age the two claims cost the
  same and neither queues. Between 35 and 41 s main's hot queue starts growing, to 170 rows and an oldest row of 4.2 s
  at the release; it then takes about 35 s to drain (S3Mb's hot mean latency over the after span is 1.9 s, the
  whole-window hot p99 4350 ms against 119 in S3Ma). With a backlog main's claim gets more expensive per row, not less:
  its `NOT EXISTS` probes every PENDING row of the hot chain it scans (up to the claim's limit), and each walks the dead
  prefix, so the claim reached 6.4 ms per call and 104 000 buffers per event in the last 5 s of the hold. C at the same
  rate keeps the hot aggregate at 12 ms mean and 42 ms oldest; its hot worker's claim reaches 4.5 ms against 1.9 clean,
  which at 40 rows/s leaves room.
- **S2 is affected, more than S3**: all aggregates, 400/s: the mean latency goes from 14 to 123 ms, the oldest row to
  432 ms, the per second p50 to 63 ms; throughput holds (398 delivered per second against 400 written) and no backlog
  grows beyond 100 rows. PostgreSQL goes from 2.6 to 16.4 ms of CPU per event (650 percent of a core).

### Which probe pays

`EXPLAIN (ANALYZE, BUFFERS)` of three claims for the hot worker's 32 buckets, capacity 100, run length 16, taken by
`explain10.sh` in S3Ye inside rolled-back transactions at 20 s into the window (before the hold), 10 and 40 s into the
hold, and 10 and 30 s after the release (`runs/S3Ye-explain/`). One execution each, so a reading is a sample of a state
that changes every few ms, not a mean.

| Claim, moment | ms | Buffers | The id-ordered scan of PENDING rows (own part) | Head gate | Run's tail | Other |
|---|---|---|---|---|---|---|
| Run claim (C), before | 0.42 | 109 | 0.2 ms, 106 buffers | 2 probes, 7 buffers | not run | |
| Run claim, held 10 s | 2.9 | 1633 | 2.5 ms, 1613 buffers (`idx_tandem_outbox_pending_id`) | 5 probes, 0.2 ms, 17 buffers | not run (no head) | |
| Run claim, held 40 s | 19.6 | 11316 | **9.4 ms, 6344 buffers** (`idx_tandem_outbox_dispatch`) | **9 probes, 4.6 ms, 1217 buffers, 1334 heap fetches** | **4.8 ms, 3728 buffers for 3 rows** | |
| Run claim, 10 s and 30 s after | 0.65, 0.41 | 80, 65 | | | | |
| Main's claim, before | 0.25 | 49 | 0.1 ms, 46 buffers | 1 probe, 3 buffers | | |
| Main's claim, held 10 s | 9.4 | 12317 | 2.7 ms, 1685 buffers | **3 probes, 6.6 ms, 10632 buffers** | | |
| Main's claim, held 40 s | **238.8** | 351797 | 8.7 ms, 7341 buffers | **11 probes, 229.7 ms, 344452 buffers**, on the unique `(aggregate_id, seq)` index, 20426 rows read per probe | | |
| Main's claim, 10 s and 30 s after | 32.3, 0.39 | 38343, 100 | | 1 probe, 31.7 ms on the unique index (10 s after) | | |
| Per-aggregate claim (C's adaptive fallback), held 10 s | 4.9 | 6662 | 1.9 ms | | | loose scan: first probe 3653 buffers, 6060 heap fetches |
| Per-aggregate claim, held 40 s | 25.3 | 29780 | 8.9 ms, 7511 buffers | | | loose scan: 22266 buffers, its first probe 21176 heap fetches |
| Per-aggregate claim, 10 s and 30 s after | 1.9, 0.66 | 306, 35 | | | | |

- **Three probes pay in the run claim, the id-ordered scan the most.** The scan that finds the candidates in id order
  walks `idx_tandem_outbox_pending_id` (or `_dispatch`), whose entries for rows that are no longer PENDING stay until
  they can be declared dead: about half of the 19.6 ms at 40 s. The head gate walks back over the hot aggregate's dead
  entries before its head (about a quarter: 1334 heap fetches for 9 probes, nearly all of them the hot head's). The
  run's tail, asked for up to 15 rows after the head, found 3 and then kept walking forward through the dead entries of
  the aggregates after the hot one until the index ended (about a quarter). Over the hold, `idx_tandem_outbox_pending_id`
  reads 9179 to 9522 entries per scan in S3 and 11740 in S2, against 2000 to 2300 for `idx_tandem_outbox_aggregate`
  (both include the scans of the queue sampler, below).
- **Main's head gate pays alone, and pays more**: at 40 s one claim takes 239 ms, 230 of them in its `NOT EXISTS`. With
  the parameters as literals, the planner chose the unique `(aggregate_id, seq)` index for the gate and read the whole
  hot aggregate, DONE rows included, for every probe, which is step 6's planner trap; the relay's own prepared claims
  in S3Mb read that index little (56 scans of one entry each during the hold, 3192 of 21 entries each after the release), so S3Mb's figures are the
  partial index's cost. On the partial index main's gate at 10 s already costs 6.6 ms for 3 probes where the run
  claim's backward gate costs 0.2 ms for 5: the `NOT EXISTS` walks each probed row's aggregate from its first entry, so
  every PENDING row behind the head pays the dead prefix again.
- **C's adaptive fallback is worse than the claim it replaces**: the id-ordered run claim, slower than its 5 ms
  threshold and nearly empty, hands over to the per-aggregate claim, whose loose scan walks every aggregate's dead
  entries from the start of the index (21176 heap fetches in one probe at 40 s). Over S3Yb's hold 15 percent of the
  claims (30 percent in its last 15 s) ran per aggregate, at 12.2 ms per call against 2.7 for the id-ordered ones;
  over S2Ya's, 53 percent at 20.4 ms against 9.5.
- **Not slowed**: mark DONE (0.11 to 0.13 ms per call before, 0.13 to 0.17 held at 300/s, 0.13 to 0.23 in S2) and the
  INSERT (0.09 to 0.10 ms before, 0.10 to 0.11 held, 0.12 to 0.16 in S2) change little.

### Recovery after the release

| Run | Hot worker's claim (cycle timing): last 5 s held, first second after | Claim ms per call (mean): before, 10 s after the release to the next autovacuum, after it | Next autovacuum on `tandem_outbox` |
|---|---|---|---|
| S3Yb, C 300/s, 45 s | 21 to 23 ms, **1.9 ms** | 0.12, **0.27 to 0.31** (162 to 198 buffers per event against 33), 0.12 | 111 s, 36 s after the release |
| S3Ye, C 300/s, 45 s | 21 ms, 1.9 ms | 0.12, 0.27 to 0.29 (161 to 212 buffers per event), 0.14 | 111 s, 36 s after |
| S3Yc, C 300/s, 20 s | 8.4 to 10.7 ms, 1.7 ms | 0.12, 0.12 (the autovacuum came 1 s after the release) | 51 s, 1 s after |
| S3Yd, C 50/s, 45 s | 4.5 ms, 2.2 ms | 0.065, 0.087 to 0.097, 0.063 | 111 s, 35 s after |
| S3Mb, main 50/s, 45 s | not measured | 0.07, 2.2 falling to 0.79 while the backlog drains (to about 105 s), then 0.20 and 0.12, 0.058 | 111 s, 36 s after |
| S2Ya, C 400/s, 45 s | | 0.15, **0.40 to 0.44**, 0.34 in the interval it falls in | 113 s, 37 s after |
| S2Yc, C 400/s, 20 s | | 0.15, 0.16 to 0.18, 0.15 | 111 s, 61 s after |

- **Most of the cost goes within a second of the release, by the scans themselves**: once no snapshot can see the old
  row versions, the first index scan to reach an entry finds its tuple dead to everyone and marks the entry dead
  (`entries per scan` of `idx_tandem_outbox_aggregate` is back to 2.9 in the first 5 s reading after S3Yb's release).
  The hot worker's claim falls from 21 to 1.9 ms in the first second.
- **The rest waits for autovacuum**: the entries are marked dead but still sit in the index pages, so a scan still
  reads the pages they fill. Until the next autovacuum pass the claim costs 2 to 3 times its clean figure (S3 at 300/s
  and S2 at 400/s after 45 s held; 1.2 to 1.5 times after 20 s, or at 50/s), with no effect on latency; the pass
  (once a minute here, at the default `autovacuum_naptime`) returns it to its clean cost at once.
- **Main recovers through its backlog first**: the hot queue formed during the hold takes 30 to 35 s to drain, the
  claim staying at 0.8 to 2.2 ms per call meanwhile, and its last part waits for the autovacuum as C's does.

### CPU and memory

From `<label>_resources.csv` (`docker stats`), per span. **The harness JVM holds the relay and the load generator
together.** CPU in percent of one core and ms per event received in the span; memory mean / max in MB.

| Run, span | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| S3Ya control, 30 to 75 s | 30, 0.99, 243 / 244 | 62, 2.05, 249 / 260 | 33, 1.09, 878 / 879 | 4.14 |
| S3Yb held 45 s | 33, 1.10, 239 / 240 | **200, 6.73**, 223 / 247 | 39, 1.31, 606 / 646 | **9.14** |
| S3Yb after | 30, 0.98, 241 / 242 | 71, 2.33, 264 / 277 | 32, 1.07, 923 / 997 | 4.38 |
| S3Ye held 45 s | 31, 1.05, 233 / 234 | 159, 5.34, 227 / 255 | 36, 1.19, 671 / 703 | 7.58 |
| S3Ye after | 30, 0.99, 234 / 234 | 76, 2.53, 271 / 282 | 34, 1.14, 731 / 852 | 4.66 |
| S3Yc held 20 s | 33, 1.11, 223 / 224 | 121, 4.08, 210 / 222 | 38, 1.29, 609 / 629 | 6.48 |
| S3Yc after | 31, 1.02, 228 / 236 | 65, 2.15, 234 / 270 | 33, 1.08, 714 / 844 | 4.25 |
| S3Ma main control, 30 to 75 s | 14, 2.78, 223 / 224 | 25, 4.93, 113 / 114 | 13, 2.60, 405 / 412 | 10.31 |
| S3Mb main held | 13, 2.77, 224 / 225 | **49, 10.57**, 119 / 123 | 12, 2.56, 407 / 413 | 15.90 |
| S3Mb main after | 13, 2.47, 226 / 229 | 45, 8.35, 122 / 127 | 17, 3.17, 428 / 443 | 13.99 |
| S3Yd C held, 50/s | 15, 2.99, 220 / 221 | 41, 8.14, 126 / 131 | 11, 2.14, 414 / 422 | 13.27 |
| S3Yd C after | 17, 3.36, 224 / 226 | 29, 5.86, 132 / 135 | 19, 3.73, 439 / 468 | 12.95 |
| S2Yb control, 30 to 75 s | 40, 1.01, 222 / 223 | 105, 2.63, 205 / 217 | 40, 1.00, 579 / 619 | 4.64 |
| S2Ya held 45 s | 42, 1.06, 225 / 226 | **650, 16.40**, 243 / 305 | 41, 1.03, 653 / 678 | **18.49** |
| S2Ya after | 41, 1.01, 228 / 228 | 132, 3.27, 294 / 327 | 42, 1.05, 900 / 952 | 5.33 |
| S2Yc held 20 s | 45, 1.15, 224 / 224 | 462, 11.76, 218 / 235 | 48, 1.22, 552 / 570 | 14.13 |
| S2Yc after | 39, 0.97, 225 / 226 | 113, 2.82, 256 / 339 | 39, 0.98, 784 / 996 | 4.77 |

- **The whole cost is PostgreSQL CPU.** At 300/s a 45 s hold triples PostgreSQL's CPU over the span (2.0 to 2.1 ms
  per event to 5.3 to 6.7), at 50/s it adds 3 to 6 ms per event (main more than C), in S2 it multiplies it by six (2.6
  to 16.4 ms, 650 percent of a core; the Docker VM's 12 CPUs were 53 percent busy, so it was not CPU bound). The JVM
  and Kafka do not change.
- **Memory does not move with the hold**: PostgreSQL's memory grows over every run, held or not (shared buffers
  touched as the table grows), and the held spans sit at or below the control's same span, except S2Ya (243 / 305 MB
  against 205 / 217), whose backends touched more of the table and index pages. The JVM stays at 220 to 245 MB.
- After the release PostgreSQL returns within 10 percent of the control, except S3Mb, which is still draining its
  backlog (8.35 ms per event).

### Instrumentation

`hold10.sh`'s queue reader runs one query a second with sequential and bitmap scans off, through the partial indexes
on `status = 0` and `status = 1`; it never reads `idx_tandem_outbox_aggregate`, but its scans are part of the entries
per scan of `idx_tandem_outbox_pending_id` (62 to 205 entries per scan in the clean spans, where the relay's own scans
read a few) and they also mark dead entries in that index after a release. It runs in the control runs too. The
`EXPLAIN` runs of S3Ye lock up to 100 rows for a few ms each (skipped by the relay) and add dead row versions; S3Ye's
hot aggregate matches S3Yb's (latency, queue, the hot worker's claim within 5 percent).

### What it implies (inference)

The cost a held snapshot adds is the number of row versions written since it was taken that a claim's index scans
must step over: every status change leaves an entry in each partial index whose predicate the old version matched,
and none of them can go before the snapshot does. All three probes of the run claim step over them, each in a
different index range: the candidates' scan over the PENDING index (every row that left PENDING since the snapshot),
the head gate over the hot aggregate's past, the tail over whatever lies after the chain's end. A fix that changes
one probe leaves the others; the id-ordered scan is the largest share at 300/s. The cost is linear in the snapshot's
age and in the write rate, and a claim that fetches one row per aggregate (main) turns it into a backlog sooner than
one that fetches a run, because its claims per event do not fall as the claim slows. The adaptive fallback to the
per-aggregate claim moves the wrong way under this condition, since its loose scan crosses every aggregate's dead
entries. Recovery needs no action: index scans clean most of it at once, autovacuum the rest at its next pass.

## Which of arm C's switches pay (step 11)

Arm C is six switches together: `wakeOnCompletion` (w), `doneAndClaim` (d), `noReclaimAfterPartial` (n),
`ackKeepsPollFloor` (a), `claimStayBackoff` (s) and `claimRun=16`. Step 11 looks for the smallest set that keeps C's
result, starting from the run claim alone. Every run is a `run-one.sh` run on this tree's build with the harness's
generator on `UPDATE ... RETURNING` (step 9), 2026-11-16 22:04 to 23:25, one session (`run-step11.sh`). Arms:

- **O**: every switch off, the spike's defaults.
- **R**: `claimRun=16` alone.
- **C**: the six.
- **R+x**: R plus the switches named by the letters above (R+d is the run claim with done and claim, R+dwan is C
  without the stay backoff).

O, R and C ran in the order O R C C R O, for S3 harsh and then for S2 400/s; R plus one switch ran once each on S3
harsh right after, a second time for the switches whose first run differed from R (d, a, s), then R+dw and R+dwa
twice each on S3 and S2, R+d once and R a third time on S2, and R+dwan last (S3, S2, S3, S2).

### The run claim alone, in the code

`claimRun` works without the other five. With `doneAndClaim` off the worker's loop is the default one: `claimAndDispatch`
claims through `claimRuns` (the run SQL in a transaction of its own, the adaptive choice of the heads' claim as with
the switch on) and sends each run's rows one after another, then `flushDone` marks DONE every row acknowledged since
the last flush with `markDoneBatch`, a second transaction; the rows of a run that were never sent are released in
`flushFailures`. Nothing in it depends on another switch: `doneAndClaim`'s combined transaction takes the run length as
a parameter, and the completion signal is skipped when `wakeOnCompletion` is off. What changes is when a run's rows
become DONE. A run's acknowledged rows reach the ack queue together, when its last send settles; the next cycle claims
first and flushes second, so its claim still sees that run IN_FLIGHT, and the aggregate's next run is claimable only
by the claim after that flush. Without the wake, the worker sleeps between those cycles: the draining pause (5 ms)
while a run is in flight, the idle delay (10 ms floor, growing on each cycle that claims nothing) once nothing is.

### S3 harsh, 400/s for 60 s, 80 percent on one aggregate

| Run | Writer commits/s, write p50 / p99 (ms) | Writer's warm-up queue drained (s into the window) | Peak queue (rows) | Hot rows delivered/s during the load | Hot p50 / p99 (ms) | Others p50 / p99 (ms) | Median of the per second p50, last 20 s (ms) | Left at the end (emptied after) | Claims, transactions per event during the load | Hot run length |
|---|---|---|---|---|---|---|---|---|---|---|
| O S3La | 393, 2.4 / 97.8 | 0 | 21938 | 31.5 | 43778 / 70058 | 25.3 / 114.9 | 44.3 (others only) | **11075** (300 s timeout) | 2.53, 7.07 | 1.00 |
| O S3Lb | 392, 2.6 / 212.1 | 8 | 22239 | 28.8 | 43778 / 70713 | 24.6 / 117.9 | 41.3 (others only) | **10810** (300 s timeout) | 2.53, 7.06 | 1.00 |
| R S3Ua | 321, 2.7 / 622.1 | 32 | 884 | 270.0 | 1014 / 6177 | 26.4 / 124.0 | 21.0 | 0 (0.1 s) | 0.74, 1.94 | 11.74 |
| R S3Ub | 393, 2.5 / 273.4 | 10 | 738 | 326.5 | 27 / 2695 | 21.6 / 106.3 | 22.1 | 0 (0.1 s) | 0.76, 1.97 | 10.39 |
| C S3Ja | 386, 2.1 / 280.8 | 6 | 15 | 309.7 | **6 / 29** | 18.4 / 106.8 | 6.4 | 0 (0.1 s) | 1.15, 2.15 | 1.95 |
| C S3Jb | 389, 2.2 / 314.9 | 5 | 14 | 312.0 | **7 / 26** | 18.0 / 106.1 | 9.2 | 0 (0.1 s) | 1.15, 2.15 | 2.05 |
| R+w S3Fw | 394, 2.7 / 281.1 | 12 | 400 | 323.0 | 22 / 1373 | 22.9 / 109.5 | 20.1 | 0 (0.1 s) | 0.97, 2.21 | 8.72 |
| R+d S3Fd | 384, 3.6 / 376.1 | 13 (queued again at 46) | 24 | 308.1 | 13 / 43 | 21.6 / 113.0 | 19.6 (writer queued) | 0 (0.1 s) | 1.03, 2.04 | 4.35 |
| R+d S3Id | 394, 2.5 / 256.1 | 10 | 23 | 314.4 | 10 / 40 | 20.4 / 107.5 | 9.8 | 0 (0.1 s) | 1.15, 2.15 | 3.45 |
| R+n S3Fn | 386, 3.3 / 353.3 | 21 | 921 | 323.6 | 278 / 3611 | 22.3 / 112.8 | 25.9 | 0 (0.1 s) | 0.68, 1.86 | 12.83 |
| R+a S3Fa | 375, 35.5 / 428.0 | never | 981 | 308.2 | 2816 / 3541 | 22.8 / 113.0 | 2313 | 0 (1.9 s) | 0.79, 1.99 | 16.00 |
| R+a S3Ia | 395, 2.5 / 264.4 | 11 | 717 | 329.1 | 26 / 2531 | 19.7 / 104.5 | 21.4 | 0 (0.1 s) | 0.86, 2.06 | 10.24 |
| R+s S3Fs | 357, 6.5 / 463.9 | 42 | 758 | 296.3 | 1741 / 5800 | 23.4 / 109.8 | 24.1 | 0 (0.1 s) | 0.74, 1.94 | 13.52 |
| R+s S3Is | 393, 2.4 / 280.8 | 13 | 704 | 326.7 | 27 / 2499 | 22.2 / 107.3 | 21.8 | 0 (0.1 s) | 0.76, 1.97 | 10.33 |
| R+dw S3Ea | 392, 2.9 / 279.0 | 9 | 15 | 313.0 | 8 / 28 | 21.1 / 105.2 | 7.2 | 0 (0.1 s) | 1.43, 2.44 | 2.25 |
| R+dw S3Eb | 392, 2.6 / 261.6 | 8 | 15 | 315.5 | 7 / 28 | 22.6 / 109.4 | 7.0 | 0 (0.1 s) | 1.46, 2.47 | 2.16 |
| R+dwa S3Za | 391, 2.8 / 303.1 | 11 | 15 | 312.8 | 8 / 27 | 18.5 / 106.6 | 6.9 | 0 (0.1 s) | 1.54, 2.54 | 2.21 |
| R+dwa S3Zb | 389, 4.1 / 365.1 | 16 (queued again at 35) | 13 | 313.0 | 10 / 27 | 18.8 / 111.1 | 8.8 | 0 (0.1 s) | 1.37, 2.34 | 2.71 |
| R+dwan S3Sa | 397, 2.0 / 194.4 | 4 | 15 | 319.9 | **6 / 24** | 18.7 / 110.3 | 5.9 | 0 (0.1 s) | 1.15, 2.16 | 1.90 |
| R+dwan S3Sb | 397, 2.0 / 201.7 | 6 | 11 | 317.4 | **6 / 21** | 18.0 / 107.3 | 6.0 | 0 (0.1 s) | 1.13, 2.15 | 1.92 |

Writer commits/s: the mean over the measured window, of the 400 asked. The writer's warm-up queue (step 9) counts as
drained at the first of three seconds in a row with a write p50 under 10 ms. The median of the per second p50 is over
every event delivered in the window's last 20 s (mostly hot rows; O delivers only the others then, its hot rows wait
in the queue). The hot run length is the mean rows per claim of the hot aggregate during the load. Duplicates, loss
and ordering violations: 0 in all 34 runs of the step (O's "lost" equals the rows still queued at the drain timeout).

- **O falls behind as before.** It delivers 29 to 32 hot rows/s while 320 are written, the queue grows by 284 to 285
  rows/s, and 10810 to 11075 rows are still queued at the 300 s drain timeout (37 to 39 hot rows/s in the drain).
  With the new generator its writer commits 392 to 393/s.
- **R delivers the hot load but keeps the warm-up's backlog.** The writer's queue of the warm-up (step 9) leaves 700 to
  900 hot rows behind in every arm without done and claim, and R holds about that many until the writer's queue drains,
  then empties it within 5 to 8 s: in S3Ua the writer queued until 32 s into the window (hot p50 / p99 1.0 / 6.2 s), in
  S3Ub until 10 s (27 ms / 2.7 s). C never holds more than 15 rows. Once the backlog is gone R's steady state is
  still slower: a median of 21 to 22 ms in the last 20 s against C's 6 to 9, with runs of 10 to 12 hot rows per claim
  against 2.
- **Done and claim is the switch that removes the backlog.** R+d's queue peaks at 23 to 24 rows (hot p50 / p99 10 to
  13 / 40 to 43 ms); R plus any other single switch behaves as R (peak 400 to 981 rows, hot p99 1.4 to 5.8 s). The
  wake then takes the hot latency to C's: R+dw 7 to 8 / 28 ms, R+dwa 8 to 10 / 27, R+dwan 6 / 21 to 24, C 6 to 7 / 26
  to 29.
- **No reclaim after a partial claim is what keeps C's claims and transactions.** Every arm with the wake and without
  it claims 1.37 to 1.54 times per event during the load and runs 2.34 to 2.54 transactions per event; R+dwan and C
  1.13 to 1.15 and 2.15 to 2.16. Without the wake the claims fall further (R 0.74 to 0.76, 1.94 to 1.97
  transactions), because the run grows while the worker sleeps.
- **The stay backoff changes nothing measurable**: R+dwan matches C on every line, and R+s matches R.
- S3Fa and S3Fs are outliers within their arm: S3Fa's writer never left its queue (write p50 35.5 ms over the window,
  PostgreSQL 310 percent), S3Fs's writer drained only 42 s in and its JVM used 104 percent of a core. Their second
  runs (S3Ia, S3Is) are within R's spread. Neither coincides with a host process noted below; the cause was not
  determined.

The hot worker over the last 30 s of the load, from the cycle timing (per hot row; a run's rows share one claim and
one mark DONE):

| Arm, runs | Hot rows/s | Rows per claim | Claim (ms) | Send to ack (ms) | Last ack of the run to its mark DONE, mean / p99 (ms) | Mark DONE (ms) | Claims, of them empty, per row | Waits per row, ms waited per row |
|---|---|---|---|---|---|---|---|---|
| R S3Ua, S3Ub | 346, 319 | 10.2, 8.9 | 2.9, 2.4 | 6.6, 5.8 | 9.2 / 25.1, 8.0 / 19.4 | 1.6, 1.8 | 0.28 / 0.17, 0.32 / 0.19 | 0.29 / 2.2, 0.32 / 2.4 |
| R+d S3Fd, S3Id | 312, 317 | 4.4, 3.2 | 3.6, 2.3 | 4.7, 2.9 | 7.0 / 25.2, 4.7 / 19.3 | 1.6, 1.1 | 0.48 / 0.25, 0.64 / 0.32 | 0.31 / 1.8, 0.34 / 1.9 |
| R+dw S3Ea, S3Eb | 316, 321 | 2.1, 2.0 | 2.4, 2.1 | 2.2, 2.0 | 1.2 / 7.2, 0.9 / 5.3 | 1.2, 1.1 | 1.01 / 0.51, 1.07 / 0.54 | 0.52 / 1.0, 0.55 / 1.0 |
| R+dwan S3Sa, S3Sb | 321, 319 | 1.8, 1.8 | 1.7, 1.8 | 1.6, 1.6 | 0.8 / 4.9, 0.8 / 4.8 | 0.9, 0.9 | 0.64 / 0.08, 0.64 / 0.07 | 0.64 / 1.6, 0.64 / 1.5 |
| C S3Ja, S3Jb | 300, 307 | 1.9, 2.1 | 2.3, 2.6 | 2.3, 2.5 | 1.4 / 12.1, 1.6 / 10.1 | 1.2, 1.4 | 0.63 / 0.09, 0.57 / 0.09 | 0.63 / 1.6, 0.57 / 1.4 |

R's acknowledged rows wait 8 to 9 ms on average for their mark DONE, the time the run ends plus the sleep before the
cycle that flushes; with done and claim alone 5 to 7 ms; with the wake added about 1 ms. Every wait that saves a row
of that, the next run starts earlier and is shorter. The wake without no reclaim after partial doubles the claims per
hot row and makes half of them empty.

CPU and memory from `<label>_resources.csv` over the measured window and the drain. **The harness JVM holds the relay
and the load generator together.** CPU in percent of one core and ms per event received; memory mean / max in MB.
O's window includes the 300 s drain, during which the relay works at 40 rows/s.

| Run | Window (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| O S3La | 364, 17877 | 11, 2.30, 227 / 235 | 53, 10.75, 234 / 300 | 12, 2.39, 632 / 925 | 15.44 |
| O S3Lb | 364, 18339 | 12, 2.38, 221 / 222 | 56, 11.19, 194 / 246 | 13, 2.53, 673 / 760 | 16.10 |
| R S3Ua | 60, 19963 | 63, 1.90, 234 / 236 | 192, 5.79, 209 / 277 | 89, 2.67, 650 / 690 | 10.36 |
| R S3Ub | 59, 23940 | 61, 1.49, 260 / 268 | 107, 2.63, 214 / 245 | 80, 1.97, 575 / 671 | 6.09 |
| C S3Ja | 59, 22784 | 54, 1.41, 243 / 250 | 106, 2.74, 207 / 293 | 67, 1.74, 643 / 990 | 5.89 |
| C S3Jb | 59, 23028 | 49, 1.25, 237 / 238 | 112, 2.86, 208 / 235 | 56, 1.45, 705 / 1002 | 5.56 |
| R+w S3Fw | 59, 23665 | 61, 1.53, 248 / 255 | 117, 2.92, 213 / 242 | 74, 1.84, 668 / 737 | 6.29 |
| R+d S3Fd | 60, 23079 | 63, 1.65, 244 / 253 | 164, 4.26, 217 / 260 | 86, 2.24, 547 / 630 | 8.15 |
| R+d S3Id | 60, 23646 | 63, 1.60, 244 / 259 | 106, 2.69, 211 / 248 | 80, 2.04, 615 / 903 | 6.33 |
| R+n S3Fn | 59, 23610 | 60, 1.51, 245 / 246 | 157, 3.92, 216 / 248 | 87, 2.17, 600 / 796 | 7.60 |
| R+a S3Fa | 61, 23309 | 72, 1.87, 234 / 241 | 310, 8.13, 219 / 260 | 105, 2.76, 547 / 668 | 12.76 |
| R+a S3Ia | 59, 24058 | 57, 1.40, 244 / 253 | 114, 2.79, 216 / 245 | 74, 1.83, 651 / 724 | 6.02 |
| R+s S3Fs | 60, 22057 | 104, 2.82, 247 / 254 | 209, 5.67, 199 / 229 | 111, 3.03, 515 / 795 | 11.52 |
| R+s S3Is | 59, 23910 | 51, 1.26, 241 / 243 | 116, 2.86, 215 / 244 | 79, 1.95, 788 / 1013 | 6.07 |
| R+dw S3Ea | 59, 23206 | 63, 1.61, 231 / 236 | 115, 2.92, 210 / 237 | 77, 1.95, 597 / 664 | 6.48 |
| R+dw S3Eb | 60, 23633 | 59, 1.50, 238 / 239 | 117, 2.96, 211 / 242 | 77, 1.95, 590 / 640 | 6.41 |
| R+dwa S3Za | 59, 23128 | 65, 1.65, 242 / 245 | 139, 3.54, 226 / 304 | 82, 2.09, 692 / 1020 | 7.28 |
| R+dwa S3Zb | 59, 22962 | 66, 1.70, 245 / 247 | 190, 4.88, 219 / 252 | 94, 2.42, 860 / 1016 | 9.00 |
| R+dwan S3Sa | 59, 23460 | 51, 1.28, 253 / 253 | 85, 2.14, 210 / 244 | 59, 1.48, 690 / 920 | 4.90 |
| R+dwan S3Sb | 60, 23850 | 55, 1.38, 237 / 238 | 95, 2.40, 213 / 297 | 69, 1.74, 834 / 909 | 5.52 |

- PostgreSQL's CPU per event follows the writer's queue more than the arm, as in step 9: 2.1 to 3.0 ms in the runs
  whose writer drained within about 15 s and did not queue again (S3Za, 3.54, the exception), 3.9 to 8.1 ms in those
  whose writer queued longer or again (S3Ua, S3Fd, S3Fn, S3Fa, S3Fs, S3Zb). Within those clean runs R (2.63), R+d (2.69), R+dw (2.92, 2.96), C (2.74, 2.86) and R+dwan
  (2.14, 2.40) do not separate beyond the spread.
- The total per event is 4.9 to 6.5 ms in every clean run of every arm that keeps up (S3Za 7.3); O's 15.4 to 16.1 is the drain
  timeout's 300 s of slow work, not a cost per row comparable with the others.
- Memory does not separate the arms: JVM means 221 to 260 MB, PostgreSQL 194 to 234, Kafka 515 to 860.

### S2, 400/s for 120 s, 8 workers

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Claims, transactions per event | Claim ms per call (database) | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|---|---|---|
| O S2La | 400, 2.6 / 8.1 | 13.6 / 37.5 / 58.1 | 1.46, 3.10 | 0.142 | 41, 1.03, 257 / 258 | 93, 2.32, 196 / 242 | 48, 1.20, 660 / 839 | 4.55 |
| O S2Lb | 400, 2.4 / 5.7 | 13.6 / 36.4 / 57.1 | 1.48, 3.12 | 0.135 | 40, 1.01, 236 / 239 | 81, 2.01, 189 / 234 | 47, 1.18, 615 / 1007 | 4.20 |
| R S2Ua | 399, 2.4 / 6.8 | 13.6 / 37.1 / 60.1 | 1.47, 3.10 | 0.168 | 41, 1.02, 243 / 245 | 85, 2.14, 205 / 257 | 44, 1.09, 865 / 1000 | 4.25 |
| R S2Ub | 396, 2.7 / 92.5 | 17.2 / 107.6 / 324.9 | 1.24, 2.83 | 0.822 | 49, 1.23, 243 / 244 | 162, 4.08, 203 / 333 | 68, 1.71, 642 / 972 | 7.02 |
| R S2Uc | 396, 2.9 / 95.6 | 17.0 / 60.0 / 165.9 | 1.28, 2.89 | 0.502 | 53, 1.34, 250 / 251 | 162, 4.09, 213 / 278 | 68, 1.71, 685 / 1006 | 7.14 |
| C S2Ja | 400, 2.6 / 6.6 | **10.0 / 31.6 / 51.5** | 1.82, 2.82 | 0.143 | 47, 1.16, 241 / 242 | 101, 2.53, 203 / 261 | 51, 1.27, 650 / 1002 | 4.96 |
| C S2Jb | 400, 2.6 / 6.1 | **10.3 / 32.0 / 51.0** | 1.74, 2.76 | 0.149 | 45, 1.13, 242 / 243 | 99, 2.47, 208 / 267 | 47, 1.18, 863 / 1010 | 4.78 |
| R+d S2Fd | 400, 3.1 / 9.0 | 11.0 / 37.5 / 56.2 | 1.89, 2.90 | 0.172 | 52, 1.30, 249 / 260 | 117, 2.92, 223 / 270 | 59, 1.47, 582 / 653 | 5.69 |
| R+dw S2Ea | 400, 2.6 / 9.2 | 12.3 / 41.1 / 67.1 | 2.08, 3.10 | 0.132 | 46, 1.15, 254 / 255 | 105, 2.62, 219 / 278 | 59, 1.47, 664 / 737 | 5.24 |
| R+dw S2Eb | 400, 2.5 / 6.4 | 13.9 / 43.9 / 63.5 | 1.86, 2.88 | 0.579 | 45, 1.13, 226 / 229 | 130, 3.24, 225 / 283 | 47, 1.18, 808 / 1017 | 5.55 |
| R+dwa S2Za | 400, 2.7 / 7.3 | 9.9 / 31.1 / 50.9 | 2.45, 3.47 | 0.125 | 50, 1.24, 238 / 238 | 112, 2.80, 200 / 246 | 56, 1.40, 754 / 1016 | 5.44 |
| R+dwa S2Zb | 399, 3.2 / 26.0 | 10.8 / 35.6 / 61.2 | 2.32, 3.32 | 0.154 | 62, 1.55, 229 / 239 | 136, 3.40, 212 / 320 | 65, 1.63, 628 / 1015 | 6.58 |
| R+dwan S2Sa | 400, 2.2 / 5.2 | **10.0 / 31.9 / 52.1** | 1.79, 2.80 | 0.125 | 41, 1.03, 231 / 236 | 87, 2.17, 197 / 312 | 41, 1.03, 750 / 763 | 4.23 |
| R+dwan S2Sb | 400, 2.2 / 5.3 | **10.1 / 31.6 / 50.9** | 1.78, 2.80 | 0.124 | 42, 1.05, 252 / 257 | 84, 2.11, 196 / 256 | 48, 1.19, 743 / 947 | 4.35 |

No run forms in S2 (run length 1.00 to 1.01 in every run). Duplicates, loss and ordering violations: 0 in every run.

- **R is O in S2** (p50 13.6 ms, p99 57 to 60 in S2Ua against O's 13.6 and 57 to 58), and **R+dwan is C** (10.0 to
  10.1 / 31.6 to 31.9 / 50.9 to 52.1 against 10.0 to 10.3 / 31.6 to 32.0 / 51.0 to 51.5, transactions per event 2.80
  against 2.76 to 2.82). C's gain over O in S2 (3.5 ms at p50, 6 ms at p99, 10 percent fewer transactions) is the
  cycle switches' of steps 3 to 5, not the run claim's.
- **The wake needs the ack keeping the poll floor in S2**, as in step 4: R+dw has p95 41 to 44 and p99 64 to 67 ms;
  R+dwa is back at 31 to 36 and 51 to 61.
- **Without no reclaim after partial the claims rise**: R+dwa claims 2.32 to 2.45 times per event and runs 3.32 to
  3.47 transactions, against 1.78 to 1.82 and 2.76 to 2.82 with it; at equal latency.
- **Two of R's three S2 runs had a spell of slow claims** late in the window (S2Ub from 93 to 117 s, S2Uc from 69 to
  102 s, the per second p50 above 20 ms throughout): the claim's mean cost per call rose from 0.17 to 0.4 to 1.7 ms,
  the share of per-aggregate claims from 5 to 10 percent to 21 to 59 percent, PostgreSQL's CPU went up to 450 to
  1090 percent of a core (S2Ub's backends also waited on WAL flushes, at 1.5 to 4 MB of WAL per second against 1.3
  before), and the writers queued behind it. S2Eb (R+dw) had slow claims too (12
  ms per call on average in the first 20 s, warm-up included) without a latency spell. No run of O, C, R+d, R+dwa or
  R+dwan had one. The host was quiet during both spells (Spotlight and media analysis idle); the cause was not
  determined, and with these three runs it cannot be told whether it belongs to R or to the session.

### Host noise

`knowledgeconstructiond` never rose above 20 percent of a core before a run. `XprotectService` was at 61 to 70 percent
before S3La, S3Id and S3Sa, and below 20 percent within 5 s each time. The harness's host sampler shows Spotlight or
media analysis (`mediaanalysisd` was at 93 percent before S3Fa) above 20 percent of a core for 20 s of S3Fd, 36 s of
S3Fn, 26 s of S3Zb and 19 s of S3Eb, and for 1 s of S3Fa; none in the other runs. Of those, S3Fd, S3Fn and S3Zb are
runs whose writer queued longer or again; S3Eb matches its pair. R+dwan ran last, after the interleaved arms, so its
match with C carries the session's drift as well.

### What it implies (inference)

- **The run claim alone could not replace C.** It carries a backlog the writer's warm-up leaves behind until the
  writer's queue drains, and in steady state its hot latency is about three times C's, because a run's rows are
  marked DONE a cycle and a sleep after the run ends, which lengthens the next run and the wait of every row in it.
- **Done and claim is the one switch the run claim cannot do without** (no backlog in either run), the wake is what
  brings the hot latency to C's, and the ack keeping the poll floor is what the wake needs in S2. Those four keep
  C's latency in both scenarios.
- **No reclaim after a partial claim pays in cost, not in latency**: without it the four-switch set claims 20 to 36
  percent more and runs 9 to 18 percent more transactions per event in S3 (during the load), 27 to 38 and 18 to 26
  percent more in S2. Whether that shows in CPU
  could not be told apart from the writer's queue in S3 (R+dwa 3.54 and 4.88 ms of PostgreSQL per event, with a
  writer that queued again in S3Zb); in S2 R+dwa used 2.80 and 3.40 ms against 2.11 to 2.53 for the sets with it.
- **The stay backoff could be dropped at no measured cost**: R+dwan matched C in every measured line of both
  scenarios, slightly better on CPU, which the order of the runs (R+dwan last, on a quieter host) can explain as well.
  It was built for the id-ordered claim's slow retries over a hot chain that the run claim no longer leaves behind;
  the step did not test a case that would need it, such as a backlog the run claim drains (a drain after an outage).
- The smallest set that kept C's result is therefore five switches (`claimRun=16`, `doneAndClaim`,
  `wakeOnCompletion`, `ackKeepsPollFloor`, `noReclaimAfterPartial`), and four if the extra claims are acceptable.

## One cycle, one switch (step 12)

The five switches that only worked together are now the worker's one cycle, with no variants, and the stay backoff is
gone. The properties `tandem.spike.doneAndClaim`, `wakeOnCompletion`, `ackKeepsPollFloor`, `noReclaimAfterPartial` and
`claimStayBackoff` no longer exist; `tandem.spike.claimRun` is the one knob left, a number, default 1. The adaptive
claim's own switches, `releaseOnMemberLoss`, `releaseOnStart` and the cycle timing are unchanged.

What one iteration of a worker's loop does now:

- **The cycle** (`RelayWorker.cycle`): the acks received since the last cycle are marked DONE and the worker claims
  up to its free capacity, both in one transaction on a `JdbcOutboxStore` (`markDoneAndClaim`; the claim alone, in a
  transaction of its own, when there is no ack). Any other store gets the two calls in that order, one transaction
  each. A cycle with acks to write claims even when the draining ramp says the claim is not due.
- **The send**: the claimed rows are split into runs, one aggregate each, in id order. A run's rows go out one after
  another, each once the previous one was acknowledged; with the default run of 1 every run is a head alone, so the
  rows of a claim go out side by side as before. A failed row ends its run and the rows after it go back to PENDING
  unsent, without an attempt.
- **The wake**: when a run ends (with a run of 1, when a send settles) the completion thread enqueues the outcomes and
  wakes its own worker, which writes them in its next cycle.
- **The wait** (`PollBackoff`): a claim that filled its capacity is followed by another at once; one that left room,
  with rows in flight, takes the 5 ms draining pause with the claim still due; a cycle that wrote outcomes and claimed
  nothing does not advance the idle backoff.
- **The stop**: no further row of a run is sent, every send in flight gets up to 5 s to settle, then the final flush
  writes the acks and releases what a run never sent. This now applies to every send in flight, not only to a run's.

A run of 1 keeps the bound on what a crash delivers again: at most one row per aggregate. `claimRun=16` raises it to
16, which stays opt-in.

### One claim statement or two

The run claim's SQL with 0 rows after the head claims exactly the heads, so it could replace the head-of-chain
statement. Measured in S2 against arm K, which is the same cycle with the head-of-chain statement (the tree before
this step, commit 23274b8, with `wakeOnCompletion`, `doneAndClaim`, `ackKeepsPollFloor` and `noReclaimAfterPartial`), it
costs the database more per claim: 0.116 and 0.117 ms against 0.101 and 0.109, at the same claims per event (1.78 to
1.79 against 1.77 to 1.79) and within the spread on PostgreSQL CPU per event (2.19 and 2.27 ms against 2.22 and 2.41)
and latency. **A run of 1 therefore keeps the head-of-chain statement (`CLAIM_SQL`, `CLAIM_BY_AGGREGATE_SQL`), and
only a run longer than 1 uses the run claim's.** The runs labelled `1` below measured the run SQL at a run of 1; the
code as it stands runs arm K's statement for that case, so arm K is what the default now does. In S3's drain the
other result holds: the run SQL's claim at a run of 1 took 0.40 and 0.41 ms per call against K's 1.06 and 1.74 (its
head gate looks backwards, `NOT EXISTS` walks the hot aggregate's DONE entries); the step did not weigh one against
the other.

Every run is a `run-one.sh` run with the harness's generator on `UPDATE ... RETURNING`, 2026-11-17 07:31 to 08:01, one
session (`run-step12.sh`), S2 in the order 1 16 K K 16 1 and then S3 harsh in the same order. Arms: **1**, this tree's
build with its defaults (run SQL at a run of 1, see above); **16**, the same with `claimRun=16`; **K**, as above.

### S3 harsh, 400/s for 60 s, 80 percent on one aggregate

| Run | Writer commits/s, write p50 / p99 (ms) | Writer's warm-up queue drained (s into the window) | Peak queue (rows) | Hot rows delivered/s during the load | Hot p50 / p99 (ms) | Others p50 / p99 (ms) | Left at the end (emptied after) | Hot drain after the load (rows/s) | Claims, transactions per event during the load | Hot run length |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 S3e1a | 393, 2.2 / 42.0 | 0 | 17748 | 93.0 | 37093 / 55738 | 20.5 / 114.2 | 0 (76.5 s) | 234.1 | 2.06, 4.36 | 1.00 |
| 16 S3e16a | 395, 2.1 / 221.3 | 8 | 18 | 315.0 | **6 / 24** | 18.7 / 108.8 | 0 (0.1 s) | nothing left | 1.13, 2.16 | 1.91 |
| K S3eKa | 394, 2.4 / 105.3 | 2 | 11765 | 193.8 | 25182 / 37159 | 21.4 / 182.5 | 0 (40.2 s) | 298.4 | 1.65, 3.11 | 1.00 |
| K S3eKb | 393, 2.3 / 57.9 | 0 | 17683 | 96.9 | 39223 / 55312 | 21.9 / 122.6 | 0 (78.4 s) | 225.0 | 2.09, 4.53 | 1.00 |
| 16 S3e16b | 395, 2.2 / 235.0 | 8 | 13 | 317.5 | **6 / 23** | 17.9 / 106.5 | 0 (0.1 s) | nothing left | 1.12, 2.14 | 1.97 |
| 1 S3e1b | 390, 2.9 / 262.7 | 14 | 18722 | 75.0 | 40436 / 59507 | 22.3 / 119.9 | 0 (85.4 s) | 222.0 | 2.11, 4.68 | 1.00 |

Columns as in step 11; the hot drain is the hot rows marked DONE per second after the writes stopped. Duplicates,
loss and ordering violations: 0 in all 12 runs of the step.

- **`claimRun=16` matches step 11's five-switch arm**: hot p50 / p99 6 / 23 to 24 ms against R+dwan's 6 / 21 to 24,
  others 17.9 to 18.7 / 106.5 to 108.8 against 18.0 to 18.7 / 107.3 to 110.3, 1.12 to 1.13 claims and 2.14 to 2.16
  transactions per event against 1.13 to 1.15 and 2.15 to 2.16, a queue that never passes 18 rows.
- **The default run of 1 falls behind on the hot aggregate, as K always did**: one hot row per cycle, 75 to 194 hot
  rows/s while 320 are written, a queue of 11765 to 18722 rows at the end of the load, emptied 40 to 85 s later at 222
  to 298 hot rows/s (step 4's K: 237 to 245, step 11's O: 37 to 39 with 10810 to 11075 rows still queued at the 300 s
  timeout). Arm 1 and arm K overlap: K's first run is the best of the four, its second as slow as arm 1's.

### S2, 400/s for 120 s, 8 workers

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Claims, transactions per event | Claim ms per call (database) |
|---|---|---|---|---|
| 1 S2e1a | 400, 2.4 / 6.2 | 10.0 / 32.1 / 52.7 | 1.79, 2.81 | 0.117 |
| 16 S2e16a | 400, 2.3 / 6.4 | 10.0 / 31.9 / 51.4 | 1.80, 2.81 | 0.127 |
| K S2eKa | 400, 2.3 / 8.5 | 10.0 / 32.8 / 51.2 | 1.77, 2.79 | 0.101 |
| K S2eKb | 400, 2.3 / 5.9 | 10.0 / 32.3 / 51.2 | 1.79, 2.80 | 0.109 |
| 16 S2e16b | 400, 2.3 / 5.9 | 10.0 / 32.4 / 51.0 | 1.79, 2.80 | 0.127 |
| 1 S2e1b | 400, 2.3 / 7.6 | 10.0 / 32.4 / 50.9 | 1.78, 2.80 | 0.116 |

No run forms in S2 (run length 1.00 in every run); duplicates, loss and ordering violations 0.

- **Every arm is step 11's five-switch result**: p50 10.0, p95 31.9 to 32.8, p99 50.9 to 52.7 ms and 2.79 to 2.81
  transactions per event, against R+dwan's 10.0 to 10.1 / 31.6 to 31.9 / 50.9 to 52.1 and 2.80. Against step 11's O
  (13.6 / 36.4 to 37.5 / 57.1 to 58.1 ms, 3.10 to 3.12 transactions per event) the default is 3.6 ms lower at p50 and
  10 percent cheaper in transactions; against step 4's K (9.9 to 10.0 / 31.7 to 32.3 / 51.2 to 51.9, 2.80) it is the
  same.
- The claim's cost per call is the one difference: 0.101 to 0.109 ms with the head-of-chain statement, 0.116 to 0.117
  with the run SQL at a run of 1, 0.127 with `claimRun=16`. That is what kept the head-of-chain statement for a run of
  1 (above).

### CPU and memory

From `<label>_resources.csv` over the measured window and the drain. **The harness JVM holds the relay and the load
generator together.** CPU in percent of one core and ms per event received; memory mean / max in MB.

| Run | Window (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| 1 S3e1a | 135, 27864 | 30, 1.46, 245 / 263 | 101, 4.88, 207 / 219 | 28, 1.35, 629 / 713 | 7.69 |
| 16 S3e16a | 60, 23707 | 53, 1.35, 238 / 248 | 93, 2.36, 199 / 226 | 69, 1.74, 724 / 998 | 5.45 |
| K S3eKa | 99, 28032 | 37, 1.31, 247 / 248 | 122, 4.30, 187 / 204 | 48, 1.71, 676 / 860 | 7.32 |
| K S3eKb | 137, 27900 | 26, 1.27, 239 / 240 | 112, 5.50, 188 / 201 | 28, 1.38, 638 / 814 | 8.15 |
| 16 S3e16b | 60, 23742 | 58, 1.47, 246 / 253 | 105, 2.65, 215 / 246 | 75, 1.89, 862 / 1006 | 6.01 |
| 1 S3e1b | 144, 27789 | 29, 1.50, 225 / 228 | 119, 6.17, 213 / 224 | 30, 1.58, 564 / 878 | 9.25 |
| 1 S2e1a | 119, 47600 | 43, 1.07, 247 / 253 | 91, 2.27, 248 / 294 | 45, 1.12, 852 / 1009 | 4.46 |
| 16 S2e16a | 119, 47566 | 42, 1.05, 248 / 249 | 90, 2.24, 202 / 259 | 47, 1.17, 673 / 837 | 4.46 |
| K S2eKa | 119, 47580 | 43, 1.07, 256 / 262 | 97, 2.41, 193 / 240 | 46, 1.14, 813 / 1017 | 4.62 |
| K S2eKb | 119, 47593 | 40, 1.00, 239 / 243 | 89, 2.22, 198 / 246 | 47, 1.17, 695 / 819 | 4.39 |
| 16 S2e16b | 119, 47598 | 42, 1.04, 241 / 242 | 90, 2.25, 210 / 262 | 50, 1.26, 891 / 1018 | 4.55 |
| 1 S2e1b | 120, 48002 | 43, 1.08, 248 / 254 | 88, 2.19, 206 / 256 | 50, 1.24, 714 / 732 | 4.51 |

- `claimRun=16` in S3 costs PostgreSQL 2.36 and 2.65 ms per event and 5.45 to 6.01 ms in all, step 11's R+dwan 2.14 to
  2.40 and 4.90 to 5.52: the same order, slightly above.
- The arms at a run of 1 spend 4.3 to 6.2 ms of PostgreSQL CPU per event in S3, most of it in the drain.
- S2 does not separate the arms: 4.39 to 4.62 ms per event in all, PostgreSQL 2.19 to 2.41; step 11's R+dwan 4.23 to
  4.35. Memory does not separate them either: JVM 225 to 256 MB mean, PostgreSQL 187 to 248, Kafka 564 to 891.

### Host noise

`spotlightknowledged` used a full core before the step and before its first run (S2e1a), then 30 to 60 percent before
every other run (it may not be stopped, so it ran throughout). `XprotectService` was at 64 percent before S2e1a and
the script waited for it. `knowledgeconstructiond` was stopped once before the step (61 percent) and never rose above
20 percent afterwards.

## Does the adaptive claim still pay (step 13)

The question: with the unified cycle of step 12, is the adaptive claim (per worker, the id-ordered claim by default and
the per-aggregate loose scan while the id-ordered one is slow and nearly empty; 2026-11-09-adaptive-claim) still worth
its code, and where.

**How the claim is chosen.** `JdbcOutboxStore`'s public constructor reads `tandem.spike.claim`: `adaptive` (the
default), `by-id` (every claim on the id-ordered statement) or `by-aggregate` (every claim on the loose scan); case
and `-`/`_` do not matter. With `adaptive`, each worker has an `AdaptiveClaim`: a claim slower than
`tandem.spike.slowClaimMs` (default 10) that returned fewer than half of its capacity in heads moves the worker to the
per-aggregate statement, where it stays while each claim costs less than the one that triggered the move and for at
most `tandem.spike.claimScanWindowMs` (default 1000); then it tries the id-ordered statement again. The statement
also depends on the run length: `CLAIM_SQL` / `CLAIM_BY_AGGREGATE_SQL` for a run of 1, `CLAIM_RUN_SQL` /
`CLAIM_RUN_BY_AGGREGATE_SQL` for longer runs. **The adaptive claim is off with `-Dtandem.spike.claim=by-id`**: every
claim is then `CLAIM_SQL` (the `NOT EXISTS` head gate) at a run of 1, and `CLAIM_RUN_SQL` (the backward head gate) at
`claimRun=16`.

Four arms on this tree's build (the uncommitted step 12 cycle), every run with the generator on `UPDATE ... RETURNING`:

| Arm | Properties | Claim statements |
|---|---|---|
| A1 | defaults | adaptive, run of 1 |
| I1 | `tandem.spike.claim=by-id` | `CLAIM_SQL` only |
| A16 | `tandem.spike.claimRun=16` | adaptive, run claim |
| I16 | `tandem.spike.claim=by-id`, `tandem.spike.claimRun=16` | `CLAIM_RUN_SQL` only |

`run-step13.sh`, 2026-11-17 08:19 to 10:28 in three sessions (the second and third added the cells the first results
left open). The share of claims taken per aggregate is the fallback's use, from `pg_stat_statements` (`pgss-sampler.sh`
counts the `WITH RECURSIVE` statements apart); it is 0 by construction in the I arms. Scenarios:

- **S2**, 400/s for 120 s, 8 workers: A1 I1 A16 I16 I1 A1 (S2gA1a to S2gA1b). The 16 arms ran once: no run forms in S2
  (step 12, run length 1.00), so the only thing they add is the run statement's cost.
- **S3 harsh**, 400/s for 60 s, 80 percent on one aggregate: A1 I1 A16 I16 I16 A16 I1 A1 (S3gA1a to S3gA1b).
- **The ramp that collapsed on main** (2026-11-09-adaptive-claim, S1W2): S1 with 2 workers, `--workers=2
  --duration=120 S1`, the same driver flags: A1 I1 A16 I16, then I1 and A1 again (S1gA1a to S1gA1b).
- **The drain after an outage** (2026-11-09-adaptive-claim, S11): the relay stopped 300 s at 200/s, `--rate=200
  --cells=relay-stop:300 S11`, about 60 000 rows over about 4000 aggregates at the restart: A1 I1 A16 I16 once each.
- **A hot backlog already there.** The harness has no scenario that stops the relay while a hot aggregate is written
  (S11's relay stop has no hot aggregate), so `pause13.sh` pauses the Kafka broker's container (`docker pause`) for 20
  s from 20 s into the window of S3 at 200/s (160 hot rows/s) for 90 s. Every send in flight waits, every worker stays at
  its capacity, nothing is marked DONE, and about 3200 hot rows queue behind the hot head before the relay can claim any
  of them; 20 s stays under the harness's 30 s delivery timeout, so no send fails and no row is retried. The harness's
  consumer reads from the same broker, so every latency includes the pause. `hold10.sh` without a hold reads the queue
  every second. A1 I1 A16 I16, then I16 and A16 again (S3pA1a to S3pA16b).
- **A snapshot held open** (step 10's `hold10.sh`, 45 s from 30 s into a 120 s window, every run a `run-diag13.sh` run,
  which is `run-diag8.sh` with the properties given as they are, analysed by `analyse10.py`): S2 at 400/s with A1 and
  I1, twice each in the order A1 I1 I1 A1 (S2hA1a, S2hI1a, S2hI1b, S2hA1b); the S3 mix at 300/s with A16 and I16
  once each (S3hA16a, S3hI16a). The S3 mix at a run of 1 was not held: at a run of 1 without the adaptive claim the hot
  aggregate already collapses at 200/s without any snapshot (below).

`analyse13.py` prints every figure below (`runs/step13_analyse13.txt`); `summarise.py` gives the S2 and S3 rows of
`summary.tsv` (S1 and S11 are outside its scope). CPU and memory come from `<label>_resources.csv` (`docker stats`):
**the harness JVM holds the relay and the load generator together**; CPU in percent of one core and ms per event
received over the span named, memory mean / max in MB. Duplicates, loss and ordering violations: 0 in all 36 runs (the
"lost" of the runs that timed out are the rows still queued).

### S2, 400/s for 120 s

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Peak queue | Claims, transactions per event | Claim ms per call | Share per aggregate (its ms per call) | Slowest claim, per aggregate / id-ordered (ms) |
|---|---|---|---|---|---|---|---|
| A1 S2gA1a | 400, 2.2 / 6.9 | 9.9 / 33.1 / 52.7 | 21 | 1.79, 2.81 | 0.092 | 0.057 (0.153) | 42.4 / 11.0 |
| I1 S2gI1a | 400, 2.2 / 5.6 | 9.9 / 32.5 / 51.8 | 21 | 1.80, 2.81 | 0.092 | 0 | 18.2 |
| A16 S2gA16a | 400, 2.3 / 5.7 | 10.0 / 32.0 / 52.0 | 20 | 1.78, 2.79 | 0.130 | 0.069 (0.181) | 15.1 / 14.2 |
| I16 S2gI16a | 400, 2.2 / 5.2 | 10.0 / 32.4 / 52.3 | 17 | 1.78, 2.80 | 0.117 | 0 | 9.4 |
| I1 S2gI1b | 400, 2.6 / 15.2 | 10.2 / 33.0 / 53.5 | 21 | 1.75, 2.78 | 0.118 | 0 | 16.1 |
| A1 S2gA1b | 400, 2.1 / 5.1 | 10.0 / 32.2 / 51.8 | 26 | 1.81, 2.81 | 0.093 | 0.050 (0.141) | 21.9 / 8.5 |

| Run | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| A1 S2gA1a | 42, 1.04, 250 / 256 | 84, 2.10, 242 / 297 | 48, 1.20, 653 / 898 | 4.34 |
| I1 S2gI1a | 42, 1.06, 255 / 269 | 79, 1.99, 186 / 233 | 41, 1.02, 646 / 789 | 4.06 |
| A16 S2gA16a | 42, 1.05, 256 / 258 | 87, 2.18, 205 / 255 | 44, 1.10, 651 / 696 | 4.32 |
| I16 S2gI16a | 41, 1.02, 254 / 255 | 86, 2.15, 198 / 259 | 40, 1.01, 687 / 1003 | 4.17 |
| I1 S2gI1b | 45, 1.12, 250 / 251 | 103, 2.58, 188 / 236 | 46, 1.16, 814 / 843 | 4.87 |
| A1 S2gA1b | 41, 1.02, 247 / 248 | 78, 1.94, 195 / 244 | 42, 1.06, 709 / 1015 | 4.02 |

**The common case does not see the adaptive claim.** Latency, claims and transactions per event are the same in all
six runs (p50 9.9 to 10.2, p99 51.8 to 53.5 ms). The fallback takes 5.0 to 6.9 percent of the claims, each at 0.14 to
0.18 ms; its slowest single call was 15 to 42 ms, against 9 to 18 ms for the id-ordered statement's slowest without
it, and neither shows in the latency. PostgreSQL CPU per event overlaps (A1 1.94 and 2.10, I1 1.99 and 2.58 ms); I1's second run is the
highest of the six, with its write p99 also the highest (15.2 ms), which reads as host noise rather than an arm effect.

### S3 harsh, 400/s for 60 s

| Run | Writer commits/s, write p50 / p99 (ms) | Hot rows delivered/s during the load | Hot p50 / p99 (ms), delivered in the window | Others p50 / p99 (ms) | Peak queue | Left at the end (emptied after) | Hot drain after the load (rows/s) |
|---|---|---|---|---|---|---|---|
| A1 S3gA1a | 394, 2.2 / 17.2 | 99.4 | 38961 / 55050, 5777 | 21.7 / 123.4 | 17588 | 0 (71.3 s) | 245.9 |
| I1 S3gI1a | 394, 2.7 / 61.9 | **5.9** | 32080 / 75825, **370** | 43.2 / 445.4 | 24902 | **23202 at the 300 s timeout** | **5.7** |
| A16 S3gA16a | 394, 2.1 / 241.9 | 315.3 | 6 / 26, 18868 | 18.8 / 106.4 | 190 | 0 (0.1 s) | nothing left |
| I16 S3gI16a | 396, 2.1 / 226.9 | 318.3 | 6 / 23, 19065 | 18.1 / 105.7 | 225 | 0 (0.1 s) | nothing left |
| I16 S3gI16b | 397, 2.0 / 169.1 | 321.0 | 6 / 23, 19227 | 19.9 / 110.0 | 234 | 0 (0.1 s) | nothing left |
| A16 S3gA16b | 395, 2.3 / 242.4 | 317.4 | 7 / 25, 19015 | 18.9 / 109.3 | 221 | 0 (0.1 s) | nothing left |
| I1 S3gI1b | 393, 2.7 / 41.9 | **6.0** | 32096 / 73990, **377** | 41.6 / 522.2 | 24337 | **22604 at the 300 s timeout** | **5.8** |
| A1 S3gA1b | 394, 2.2 / 31.9 | 99.5 | 41288 / 55378, 5764 | 21.9 / 119.0 | 17733 | 0 (74.4 s) | 238.2 |

| Run | Claims, transactions per event, load / drain | Claim ms per call, load / drain | Share per aggregate, load / drain | Id-ordered / per-aggregate ms per call, load | Hot worker's claim p50 in the drain (ms) | Slowest claim, per aggregate / id-ordered (ms) |
|---|---|---|---|---|---|---|
| A1 S3gA1a | 1.95, 4.21 / 1.26, 1.30 | 2.740 / 1.510 | 0.862 / 0.860 | 9.564 / 1.651 | 1.40 | 24.2 / 661.3 |
| I1 S3gI1a | 2.43, 7.20 / 11.06, 11.88 | 18.782 / 30.475 | 0 / 0 | 18.782 | **174.37** | 1284.3 |
| A16 S3gA16a | 1.15, 2.14 / | 0.195 / | 0.023 / | 0.194 / 0.234 | | 7.7 / 10.6 |
| I16 S3gI16a | 1.15, 2.14 / | 0.172 / | 0 / | 0.172 | | 18.0 |
| I16 S3gI16b | 1.14, 2.15 / | 0.136 / | 0 / | 0.136 | | 22.2 |
| A16 S3gA16b | 1.11, 2.12 / | 0.187 / | 0.029 / | 0.186 / 0.233 | | 11.1 / 10.2 |
| I1 S3gI1b | 2.40, 7.14 / 10.91, 11.61 | 18.559 / 30.130 | 0 / 0 | 18.559 | **171.48** | 504.2 |
| A1 S3gA1b | 2.01, 4.26 / 1.27, 1.30 | 2.608 / 1.630 | 0.883 / 0.849 | 10.156 / 1.611 | 1.45 | 21.9 / 363.6 |

| Run | Span (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| A1 S3gA1a | 130, 27978 | 28, 1.32, 243 / 244 | 115, 5.33, 186 / 200 | 29, 1.36, 584 / 677 | 8.01 |
| I1 S3gI1a | 364, 6737 | 8, 4.40, 249 / 251 | **237, 127.83**, 182 / 188 | 6, 3.22, 459 / 512 | **135.45** |
| A16 S3gA16a | 59, 23296 | 60, 1.52, 244 / 246 | 90, 2.28, 206 / 233 | 72, 1.84, 825 / 897 | 5.64 |
| I16 S3gI16a | 59, 23405 | 49, 1.24, 240 / 240 | 96, 2.41, 203 / 283 | 62, 1.57, 748 / 826 | 5.23 |
| I16 S3gI16b | 59, 23503 | 49, 1.22, 249 / 256 | 76, 1.91, 192 / 221 | 62, 1.56, 742 / 1015 | 4.69 |
| A16 S3gA16b | 59, 23370 | 57, 1.43, 255 / 264 | 95, 2.39, 207 / 234 | 66, 1.67, 666 / 751 | 5.49 |
| I1 S3gI1b | 364, 6916 | 8, 4.01, 240 / 242 | **237, 124.56**, 182 / 244 | 7, 3.46, 505 / 578 | **132.03** |
| A1 S3gA1b | 133, 28080 | 28, 1.32, 242 / 246 | 109, 5.18, 188 / 201 | 33, 1.56, 668 / 990 | 8.06 |

(The span is the measured window plus the drain; I1's runs end at the drain timeout, so their events are few and
their CPU per event is the cost of a collapsed relay, not a comparable rate.)

- **At the default run of 1 the adaptive claim is what keeps S3 harsh from collapsing.** Without it the hot aggregate
  is delivered at 5.7 to 6.0 rows/s, during the load and after it, the hot worker's cycle takes 171 to 177 ms (its
  claim alone 171 to 174 ms at the median, the slowest 0.5 to 1.3 s), and 22604 and 23202 rows are still queued at the
  300 s drain timeout, while PostgreSQL burns 2.4 cores. This is the collapse of 2026-11-08-claim-hot-chain on main
  (about 4 hot rows/s, 26 ms per claim over all workers, 18373 rows left), which the unified cycle does not change:
  `CLAIM_SQL`'s `NOT EXISTS` walks the hot chain on every claim. With it, 86 to 88 percent of the claims run per
  aggregate, at 1.6 ms during the load and 0.4 to 0.5 ms in the drain, the hot worker's claim is 1.4 ms, and the
  queue of 17376 to 17494 rows empties in 71 to 74 s at 238 to 246 hot rows/s, as step 12 measured for arm 1 and K.
- **At a run of 16 it changes nothing measurable.** The run claim keeps the hot chain under 240 rows, the id-ordered
  run claim costs 0.14 to 0.19 ms, the fallback takes 2.3 to 2.9 percent of the claims, and latency, claims per event
  and CPU are the same with and without it (hot 6 to 7 / 23 to 26 ms, 2.12 to 2.15 transactions per event, 4.69 to
  5.64 ms of CPU per event in all).

### The ramp with 2 workers (S1)

| Run | Ceiling (lowest failing) | Writer commits/s, mean / at the top steps | Peak queue | Collapse after the writer outran the relay | Share per aggregate, whole ramp (in the collapse) | Claim ms per call, whole ramp (in the collapse) | Slowest claim, per aggregate / id-ordered (ms) | Drain after the load (s) |
|---|---|---|---|---|---|---|---|---|
| A1 S1gA1a | 2800 (3200) | 1153 / 2006 to 2374 | 304 | none | 0.163 | 1.147 | 53.1 / 48.2 | 0.1 |
| I1 S1gI1a | 6400 (9600) | 1225 / 2171 to 2481 | 10834 | **yes**: at the 9600 step, delivered 633 then 352/s over 25 s | 0 | 2.052 (312.8) | 1059.9 | 25.4 |
| A16 S1gA16a | 1500 (1600) | 879 / 1430 to 1567 | 158 | none | 0.206 | 0.976 | 98.2 / 125.1 | 0.1 |
| I16 S1gI16a | 2800 (3000) | 1201 / 2150 to 2293 | 2933 | none: delivered 2018/s, then 2752/s | 0 | 1.732 (11.5) | 175.4 | 0.1 |
| I1 S1gI1b | 2800 (3200) | 1195 / 2141 to 2197 | 238 | none | 0 | 1.021 | 81.6 | 0.1 |
| A1 S1gA1b | 2800 (2900) | 1200 / 2124 to 2489 | 16535 | **yes**: at the 2900 step, delivered 120 then 336/s over 40 s | 0.173 (**0.000**) | 2.731 (621.2) | 68.2 / 1937.6 | 39.6 |

| Run | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| A1 S1gA1a | 75, 0.65, 248 / 310 | 227, 1.96, 212 / 381 | 57, 0.49, 621 / 863 | 3.11 |
| I1 S1gI1a | 73, 0.66, 271 / 340 | 245, 2.21, 215 / 371 | 51, 0.46, 757 / 971 | 3.32 |
| A16 S1gA16a | 68, 0.77, 255 / 313 | 185, 2.10, 210 / 317 | 62, 0.71, 755 / 1012 | 3.58 |
| I16 S1gI16a | 76, 0.63, 250 / 297 | 249, 2.07, 214 / 382 | 59, 0.49, 755 / 1006 | 3.18 |
| I1 S1gI1b | 77, 0.65, 258 / 330 | 236, 1.96, 205 / 363 | 60, 0.50, 748 / 1006 | 3.11 |
| A1 S1gA1b | 66, 0.64, 269 / 333 | 233, 2.28, 227 / 387 | 50, 0.48, 782 / 1023 | 3.40 |

- **The writer limits the ramp, not the relay**: in every run the writer tops out at 2000 to 2500 commits/s and the
  relay keeps up with it while the backlog stays small (up to the 3200 to 12800 steps), at a ceiling that the ramp's
  tolerance rule brackets between 1500 and 6400 according to a transient. The ceilings do not separate the arms.
- **The collapse comes back with and without the adaptive claim.** When the offered rate (2900 or 9600/s) briefly ran
  the writer above the relay and the backlog passed a few thousand rows, two runs at a run of 1 collapsed: I1a (claims
  at 313 ms, 352 rows/s delivered) and A1b (claims at 621 ms, 120 to 336 rows/s, the slowest claim 1.9 s). In A1b the
  fallback took **no** claim during the collapse: with 16 000 rows over 1024 aggregates queued, each slow claim still
  came back about half full (0.02 claims per event, about 50 rows each), so the rule's "nearly empty" condition never
  held. Both collapsed runs
  recovered once the ramp's rate fell (25 and 40 s of drain). The run of 16 did not collapse in its one run without the
  adaptive claim (I16a: a backlog of 2933 rows, delivered at 2752/s). So the early collapse of main's S1W2 run in
  2026-11-09-adaptive-claim (at the 1600 step) did not recur in any arm, and the late one did in both, which is the
  overload that document already found the adaptive claim does not avoid.

### The drain after an outage (S11, relay stopped 300 s at 200/s)

| Run | Backlog at the restart | Queue back to its baseline (harness's recovery) | Delivered/s while draining | Claim ms per call over the drain | Share per aggregate over the drain (its ms) | Slowest claim, per aggregate / id-ordered (ms) | Outage window p50 / p99 (ms) |
|---|---|---|---|---|---|---|---|
| A1 S11gA1a | 59995 | 6.0 s (6.1) | 8962 | 6.233 | 0.147 (3.230) | 255.2 / 68.4 | 147718 / 297271 |
| I1 S11gI1a | 60007 | 5.9 s (6.1) | 8978 | 5.897 | 0 | 51.5 | 147718 / 297271 |
| A16 S11gA16a | 60005 | 8.0 s (7.9) | 7021 | 13.454 | 0.027 (1.437) | 4.3 / 101.3 | 147849 / 297271 |
| I16 S11gI16a | 60004 | 7.9 s (7.4) | 6955 | 12.292 | 0 | 116.0 | 147980 / 297009 |

| Run | Drain: JVM / PostgreSQL / Kafka CPU %, total CPU ms/event | Whole run (360 s): JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|
| A1 S11gA1a | 252 / 543 / 315, 1.24 | 23, 1.16, 246 / 394 | 39, 1.96, 168 / 266 | 16, 0.79, 443 / 584 | 3.91 |
| I1 S11gI1a | 224 / 425 / 298, 1.05 | 23, 1.13, 250 / 364 | 38, 1.90, 165 / 263 | 15, 0.76, 430 / 538 | 3.79 |
| A16 S11gA16a | 257 / 740 / 285, 1.83 | 24, 1.19, 245 / 380 | 43, 2.17, 175 / 279 | 15, 0.74, 431 / 536 | 4.10 |
| I16 S11gI16a | 165 / 504 / 202, 1.25 | 21, 1.05, 235 / 374 | 41, 2.06, 178 / 276 | 14, 0.71, 481 / 555 | 3.83 |

Writer 200 commits/s, write p50 / p99 2.9 / 4.1 to 4.2 ms (per second medians) in all four.

- **A wide backlog is drained the same with and without the fallback**: 6.0 against 5.9 s at a run of 1, 8.0 against
  7.9 s at 16. It takes 15 percent of the claims at a run of 1 and 3 percent at 16, and its slowest call (255 ms in A1)
  is the loose scan over thousands of aggregates that 2026-11-09-adaptive-claim found expensive, and the worker
  goes back to the id-ordered claim. CPU over the drain is lower without it (1.05 against 1.24, 1.25 against 1.83 ms per event), one run
  each. The same document measured 10 to 11 s with its own recovery figure for both main and the adaptive claim.
- A run of 16 drains this backlog 2 s slower than a run of 1, with and without the fallback: its claim costs 12 to 13
  ms per call against 6, for chains of about 15 rows per aggregate.

### A hot backlog already there (S3 at 200/s, the broker paused 20 s)

| Run | Hot queue before the pause (mean) | Hot queue at its peak (oldest, ms) | Caught up after the pause (hot queue back under 2 x its mean before + 20 rows for 5 s) | Hot rows drained/s while catching up | Claim ms per call while catching up | Share per aggregate, catching up / whole load | Hot p50 / p99, others p50 / p99 (ms) | Left at the end |
|---|---|---|---|---|---|---|---|---|
| A1 S3pA1a | 111 | 3317 (20739) | 63.0 s, only after the writes stopped (queue 3049 at the load's end, emptied 13.5 s later) | 177 | 2.374 | 0.544 / 0.341 | 20038 / 20873, 43.6 / 19202 | 0 |
| I1 S3pI1a | **3532, growing** | 8753 (54711) | **never** | | 10.762 (load), 20.536 (drain) | 0 | 26886 / 95879, 60.2 / 19284 | **12443 at the 300 s timeout** |
| A16 S3pA16a | 1.8 | 3240 (20074) | **7.9 s** | **572** | 2.111 | 0.288 / 0.067 | 11 / 19808, 42.0 / 19186 | 0 |
| I16 S3pI16a | 2.0 | 3253 (20287) | 20.9 s | 316 | 5.295 | 0 | 15 / 20185, 42.7 / 19235 | 0 |
| I16 S3pI16b | 1.9 | 3279 (20435) | 20.9 s | 314 | 5.625 | 0 | 15 / 20333, 45.0 / 19382 | 0 |
| A16 S3pA16b | 2.2 | 3210 (20130) | **8.9 s** | **524** | 2.253 | 0.303 / 0.057 | 11 / 19857, 45.7 / 19005 | 0 |

| Run | Catching up: total CPU ms/event (PostgreSQL CPU %, ms/event) | Whole run: JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|
| A1 S3pA1a | 8.22 (116, 5.29) | 35, 1.97, 238 / 251 | 92, 5.23, 144 / 164 | 32, 1.81, 518 / 641 | 9.01 |
| I1 S3pI1a | | 8, 4.09, 237 / 246 | 168, 84.99, 144 / 151 | 6, 3.06, 447 / 466 | 92.15 |
| A16 S3pA16a | 4.95 (98, 1.39) | 39, 1.95, 242 / 252 | 47, 2.36, 148 / 180 | 31, 1.55, 732 / 1000 | 5.87 |
| I16 S3pI16a | 6.36 (150, 3.83) | 33, 1.66, 241 / 244 | 71, 3.57, 142 / 162 | 30, 1.49, 637 / 850 | 6.72 |
| I16 S3pI16b | 7.75 (162, 4.17) | 36, 1.81, 233 / 240 | 75, 3.73, 152 / 174 | 42, 2.11, 694 / 1010 | 7.65 |
| A16 S3pA16b | 6.48 (107, 1.64) | 39, 1.94, 245 / 251 | 48, 2.39, 145 / 165 | 35, 1.75, 715 / 1005 | 6.08 |

Writer 198 to 200 commits/s, write p50 / p99 2.3 to 2.4 / 4.3 to 6.1 ms in all six. The hot and others p99 of every
run is the pause itself.

- **At a run of 16 the fallback is what drains an existing chain fast**: the 3200 hot rows queued behind the head are
  gone 7.9 and 8.9 s after the broker returns with it, 20.9 s twice without it, at 524 to 572 hot rows/s against 314
  to 316. The id-ordered run claim walks the chain to find its head (5.3 to 5.6 ms per call while catching up, against
  2.1 to 2.3 with 29 to 30 percent of the claims per aggregate), and PostgreSQL spends 3.8 to 4.2 ms per event on it
  against 1.4 to 1.6. Once the chain is gone the two arms are the same (0.10 and 0.13 ms per claim).
- **At a run of 1, 160 hot rows/s is already too much without it**: I1's hot queue was 3532 rows and growing before the
  pause, and 12443 rows were left at the timeout. With it the relay holds the rate (a hot queue of about 111 rows) but
  drains only 17 rows/s faster than they are written, so the 3200 rows of the pause stay until the writes stop.

### A snapshot held open 45 s

Per span, from `analyse10.py` (`runs/<label>_analyse10.txt`; the spans are the 30 s before, the 45 s held, the 45 s
after; queues and latency by Little's law from `hold10.sh`'s queue readings, claims from `pg_stat_statements`,
PostgreSQL CPU from `/proc` and from `docker stats`).

| S2 at 400/s, held span | A1 S2hA1a | I1 S2hI1a | I1 S2hI1b | A1 S2hA1b |
|---|---|---|---|---|
| Events/s received | 396 | 406 | 400 | 400 |
| Queue mean / max, oldest (ms) | 19 / 49, **345** | 12 / 31, 156 | 12 / 20, 180 | 16 / 40, **301** |
| Mean latency, Little (ms); same before the hold | **47.8**; 16.3 | 30.2; 15.6 | 30.1; 15.1 | **39.5**; 14.0 |
| Per second p50 median, p99 median / max (ms) | 18.3, 70 / 205 | 16.0, 51 / 81 | 16.3, 51 / 102 | 17.4, 69 / 114 |
| Claims per event, ms per call, µs per event | 1.22, **5.848**, 7127 | 1.38, 4.675, 6450 | 1.39, 4.636, 6440 | 1.25, **6.003**, 7507 |
| Share of claims per aggregate | 0.15 | 0 | 0 | 0.12 |
| `idx_tandem_outbox_aggregate` entries per scan | 714 | 38 | 41 | 816 |
| PostgreSQL CPU ms/event, `/proc` | 10.14 | 9.21 | 9.17 | 9.91 |
| JVM CPU %, ms/event, mem | 50, 1.26, 246 / 257 | 46, 1.13, 244 / 244 | 45, 1.14, 254 / 255 | 44, 1.10, 248 / 248 |
| PostgreSQL CPU %, ms/event, mem | 448, 11.32, 224 / 265 | 406, 10.00, 217 / 246 | 402, 10.11, 212 / 250 | 459, 11.54, 224 / 257 |
| Kafka CPU %, ms/event, mem | 49, 1.24, 672 / 677 | 52, 1.27, 980 / 1002 | 47, 1.18, 670 / 677 | 46, 1.15, 699 / 742 |
| Total CPU ms/event | 13.82 | 12.40 | 12.44 | 13.79 |
| After the release: claim ms per call, total CPU ms/event | 0.255, 5.48 | 0.192, 6.22 | 0.187, 4.99 | 0.213, 4.94 |

| S3 mix at 300/s, run of 16, held span | A16 S3hA16a | I16 S3hI16a |
|---|---|---|
| Hot delivered/s; hot queue mean / max, oldest (ms) | 239; 12 / 29, 154 | 240; 10 / 28, 149 |
| Hot mean latency, Little (ms); others | 50.1; 40.8 | 42.7; 45.6 |
| Per second p50 median, p99 median / max (ms) | 26.5, 98 / 115 | 23.8, 100 / 128 |
| Claims per event, ms per call, µs per event | 1.03, 2.343, 2425 | 0.99, 3.817, 3788 |
| Share of claims per aggregate | 0.10 | 0 |
| PostgreSQL CPU ms/event, `/proc` | 4.30 | 5.77 |
| JVM CPU %, ms/event, mem | 30, 1.01, 254 / 254 | 31, 1.06, 242 / 242 |
| PostgreSQL CPU %, ms/event, mem | 145, 4.87, 225 / 268 | 189, 6.35, 215 / 262 |
| Kafka CPU %, ms/event, mem | 38, 1.26, 562 / 594 | 41, 1.37, 781 / 996 |
| Total CPU ms/event | 7.13 | 8.78 |
| Whole window hot p50 / p99, others (ms) | 8.9 / 65.7, 23.4 / 114.8 | 8.8 / 60.2, 24.0 / 115.5 |

- **In S2 the held snapshot is better without the fallback**, in both pairs: the mean latency over the hold rises to
  30 ms without it and to 40 to 48 ms with it, the oldest row to 156 to 180 ms against 301 to 345, the per second p99
  stays at 51 ms against 69 to 70; claims cost 4.6 to 4.7 ms per call against 5.8 to 6.0, PostgreSQL 10.0 to 10.1 ms of
  CPU per event against 11.3 to 11.5 (`docker stats`). The fallback's share climbs with the snapshot's age (S2hA1a:
  0.20 at 30 s, 0.36 at 36 s, 0.51 at 42 s of age, its claims 11 to 22 ms per call where I1's 5 s readings at the same
  ages are 6 to 10), and its loose scan reads 714 to 816 entries of `idx_tandem_outbox_aggregate` per scan against 38
  to 41. Step 10 saw the same (53 percent per aggregate in S2Ya, 20.4 ms against 9.5).
- **In the S3 mix at a run of 16 the pair does not separate.** A16 had the cheaper claims (2.3 ms against 3.8) and the
  higher hot latency (50 against 43 ms), one run each; step 10's two runs of the same arm with the adaptive claim
  spread from 2.5 to 4.1 ms per call. The fallback took 10 percent of the claims.

### Code the adaptive claim carries

`AdaptiveClaim.java` (59 lines) and `AdaptiveClaimTest.java` (69 lines); in `JdbcOutboxStore`, the two per-aggregate
statements `CLAIM_BY_AGGREGATE_SQL` and `CLAIM_RUN_BY_AGGREGATE_SQL` (about 50 lines with their comments), the three
properties `tandem.spike.claim`, `tandem.spike.slowClaimMs`, `tandem.spike.claimScanWindowMs`, the `ClaimStrategy`
enum, the per-worker state map, `claimModeOf`, the package-private constructor's three arguments and the adaptive
branch of `claimOn` (about 45 lines); in the integration tests, one test of the switch in `JdbcOutboxStoreIT` and the
parameterisation over the strategy of three tests there, of `MarkDoneAndClaimIT`'s tests and of most of `RunClaimIT`'s
(9 and 37 references to `ClaimStrategy`), which run every claim test once per statement.

### Host noise

`spotlightknowledged` used a full core before the first run; the script waited 60 s for it, then ran (S2gA1a), and it
was at 31 to 33 percent of a core before the next three runs (S2gI1a, S2gA16a, S2gI16a), absent from the five busiest
processes afterwards. `XprotectService` was at 61 percent before the first wait. `knowledgeconstructiond` never
appeared. Every other check found Docker's VM and Docker's backend (15 to 107 percent) and the Claude apps. The runs
took 2 h 9 min against a budget of 90 minutes.

### What it implies (inference)

- **The adaptive claim still pays at the default run of 1, and that is where it matters**: without it a hot aggregate
  of 160 rows/s or more collapses to about 6 rows/s and its queue grows without bound, which is the defect the fallback
  was built for, unchanged by the unified cycle (`CLAIM_SQL`'s `NOT EXISTS` still walks the chain on every claim).
  Deleting it as the code stands would put that collapse back in the default configuration.
- **At a run of 16 it pays only for a chain that already exists** (2.4 times faster catch-up after a pause: 8 to 9 s
  against 21 s for 3200 hot rows, 2.2 to 2.8 ms less PostgreSQL CPU per event while catching up), and nothing in
  steady state.
- **What it costs**: nothing measurable in S2 or S3 without a snapshot; with a snapshot held 45 s in S2, 9 to 18 ms
  more mean latency, 120 to 190 ms older oldest row and 12 to 15 percent more PostgreSQL CPU during the hold; a loose scan of up to
  255 ms at the start of a wide drain, with no effect on its time. It does not prevent
  the collapse of an overload with a wide backlog (S1), and does not hurt it.
- **Recommendation: keep it, in a narrower form.** Keep the fallback and its two statements; drop the three properties
  (the threshold and window become constants at today's 10 ms and 1 s, and `by-id` and `by-aggregate` stay reachable
  only through the package-private constructor that the tests use), which removes the configuration without touching
  the behaviour. Deleting the mechanism outright is only safe after the default head claim stops walking a hot chain,
  for instance a run of 1 through `CLAIM_RUN_SQL`'s backward head gate: step 12 measured that statement at 0.40 ms per
  call in S3's drain, but with the adaptive claim on and 77 percent of the claims per aggregate, so whether it avoids
  the collapse alone was not measured. Neither was a way to keep the fallback from firing under a held snapshot (it
  fires because every claim slows down, not because a chain exists).

## One claim statement without the adaptive claim (step 14)

The question: if every claim, a run of 1 included, went through `CLAIM_RUN_SQL` (the backward head gate) with the
adaptive claim off, would the relay hold up on its own? If it did, the adaptive claim, its two per-aggregate statements,
`CLAIM_SQL` and the three properties could go, leaving one claim statement.

**The variant** is not in the repository: a copy of this working tree with the routing in `JdbcOutboxStore.claimOn`
changed so that a run of 1 also takes the run claim's statement (with 0 rows after the head, which claims exactly the
heads, as step 12 measured):

```diff
@@ -423,15 +423,13 @@
                                               String workerId, Duration lease, int batchSize, int maxRun)
             throws java.sql.SQLException {
         boolean byId = mode == AdaptiveClaim.Mode.BY_ID;
-        String sql = maxRun > 1 ? (byId ? CLAIM_RUN_SQL : CLAIM_RUN_BY_AGGREGATE_SQL) : (byId ? CLAIM_SQL : CLAIM_BY_AGGREGATE_SQL);
+        String sql = byId ? CLAIM_RUN_SQL : CLAIM_RUN_BY_AGGREGATE_SQL;
         return Jdbc.withStatement(conn, sql, ps -> {
             int i = 1;
             ps.setArray(i++, conn.createArrayOf("integer", buckets.toArray()));
             ps.setInt(i++, batchSize);
-            if (maxRun > 1) {
-                ps.setInt(i++, maxRun - 1);
-                ps.setInt(i++, batchSize);
-            }
+            ps.setInt(i++, maxRun - 1);
+            ps.setInt(i++, batchSize);
             ps.setString(i++, workerId);
             ps.setLong(i, lease.toMillis());
             return Jdbc.withResultSet(ps, rs -> {
```

With it, `tandem-jdbc`'s 258 unit tests and 259 integration tests pass: no test pins `CLAIM_SQL` as the statement of a
run of 1.

Arms, every run with the generator on `UPDATE ... RETURNING`:

| Arm | Build | Properties | Claim statements |
|---|---|---|---|
| V1 | the variant | `tandem.spike.claim=by-id` | `CLAIM_RUN_SQL` only, run of 1 (the candidate) |
| A1 | this tree | defaults | `CLAIM_SQL` and the adaptive claim, run of 1 (today's default) |
| V16 | the variant | `tandem.spike.claim=by-id`, `tandem.spike.claimRun=16` | `CLAIM_RUN_SQL` only, run of 16 |

V16 runs the same SQL as step 13's I16, so it ran only where step 13 has no I16 run (S2 with a held snapshot); everywhere
else the I16 figures of step 13 stand for it. `run-step14.sh`, 2026-11-17 12:05 to 13:28, one session, Gradle daemons
stopped in both trees first. Scenarios, in the order run:

- **S2**, 400/s for 120 s: V1 A1 A1 V1 (S2mV1a, S2mA1a, S2mA1b, S2mV1b).
- **S3 harsh**, 400/s for 60 s, 80 percent on one aggregate: V1 A1 A1 V1 (S3mV1a to S3mV1b).
- **A hot backlog already there** (step 13's `pause13.sh`: S3 at 200/s for 90 s, the broker paused 20 s from 20 s
  into the window): V1 A1 A1 V1 (S3nV1a to S3nV1b).
- **A snapshot held 45 s** in S2 at 400/s (`hold10.sh`, every run a `run-diag13.sh` run, analysed by `analyse10.py`):
  V1 A1 A1 V1 V16 (S2nV1a, S2nA1a, S2nA1b, S2nV1b, S2nV16a).
- **S11**, the relay stopped 300 s at 200/s: V1 A1 once each (S11mV1a, S11mA1a).
- **S1** with 2 workers: V1 A1 once each (S1mV1a, S1mA1a).

`analyse13.py` prints the figures of S2, S3, S11 and S1 (`runs/step14_analyse13.txt`), `analyse10.py` those of the held
runs (`runs/<label>_analyse10.txt`), `summarise.py` the S2 and S3 rows of `summary.tsv`. CPU and memory come from
`<label>_resources.csv` (`docker stats`): **the harness JVM holds the relay and the load generator together**; CPU in
percent of one core and ms per event received over the span named, memory mean / max in MB. Duplicates, loss and
ordering violations: 0 in all 17 runs (the "lost" of the runs that timed out are the rows still queued).

### S2, 400/s for 120 s

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Peak queue | Claims, transactions per event | Claim ms per call (µs per event) | Share per aggregate (its ms per call) | Slowest claim, per aggregate / id-ordered (ms) |
|---|---|---|---|---|---|---|---|
| V1 S2mV1a | 400, 2.2 / 7.9 | 10.0 / 33.0 / 53.1 | 26 | 1.79, 2.80 | 0.106 (190) | 0 | 10.9 |
| A1 S2mA1a | 400, 2.1 / 5.7 | 9.9 / 32.3 / 51.3 | 24 | 1.81, 2.81 | 0.094 (171) | 0.060 (0.154) | 20.5 / 9.9 |
| A1 S2mA1b | 400, 2.2 / 7.6 | 10.1 / 32.3 / 51.8 | 61 | 1.79, 2.81 | 0.099 (177) | 0.071 (0.174) | 17.8 / 20.6 |
| V1 S2mV1b | 400, 2.2 / 5.3 | 10.0 / 31.7 / 51.0 | 20 | 1.80, 2.80 | 0.106 (191) | 0 | 20.6 |
| I16 S2gI16a (step 13) | 400, 2.2 / 5.2 | 10.0 / 32.4 / 52.3 | 17 | 1.78, 2.80 | 0.117 (208) | 0 | 9.4 |

| Run | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| V1 S2mV1a | 43, 1.07, 244 / 245 | 87, 2.17, 245 / 290 | 48, 1.19, 744 / 1053 | 4.44 |
| A1 S2mA1a | 38, 0.95, 252 / 252 | 77, 1.93, 196 / 243 | 44, 1.10, 596 / 682 | 3.98 |
| A1 S2mA1b | 42, 1.05, 247 / 250 | 83, 2.08, 200 / 310 | 49, 1.24, 883 / 1004 | 4.37 |
| V1 S2mV1b | 40, 0.99, 246 / 246 | 81, 2.03, 201 / 305 | 46, 1.16, 685 / 852 | 4.18 |
| I16 S2gI16a (step 13) | 41, 1.02, 254 / 255 | 86, 2.15, 198 / 259 | 40, 1.01, 687 / 1003 | 4.17 |

**The common case does not separate the arms.** Latency (p50 9.9 to 10.1, p99 51.0 to 53.1 ms), claims and
transactions per event are the same. The run claim at a run of 1 costs 0.106 ms per call against 0.094 to 0.099 for
today's mix (A1's id-ordered `CLAIM_SQL` alone 0.090 to 0.093), 7 to 13 percent more, 190 against 171 to 177 µs of claim
per event, as step 12 measured (0.116 to 0.117 against 0.101 to 0.109). PostgreSQL CPU per event overlaps (V1 2.03 and
2.17 ms, A1 1.93 and 2.08), total CPU too (4.18 and 4.44 against 3.98 and 4.37).

### S3 harsh, 400/s for 60 s

| Run | Writer commits/s, write p50 / p99 (ms) | Hot rows delivered/s during the load | Hot p50 / p99 (ms), delivered in the window | Others p50 / p99 (ms) | Peak queue | Left at the end (emptied after) | Hot drain after the load (rows/s) |
|---|---|---|---|---|---|---|---|
| V1 S3mV1a | 394, 1.8 / 5.2 | **4.9** | 33653 / 75039, **307** | 27.0 / 378.4 | 24579 | **23029 at the 300 s timeout** | **5.2** |
| A1 S3mA1a | 394, 2.2 / 23.0 | 101.4 | 36372 / 54034, 5917 | 20.8 / 122.4 | 17201 | 0 (67.8 s) | 253.9 |
| A1 S3mA1b | 394, 2.2 / 9.2 | 106.6 | 39911 / 53936, 6228 | 22.1 / 121.9 | 17207 | 0 (69.3 s) | 248.6 |
| V1 S3mV1b | 394, 1.8 / 7.5 | **5.0** | 35160 / 75235, **300** | 28.8 / 363.8 | 24478 | **22914 at the 300 s timeout** | **5.2** |

| Run | Claims, transactions per event, load / drain | Claim ms per call, load / drain | Share per aggregate, load / drain | Hot worker's claim p50 / p99 in the drain (ms) | Slowest claim, per aggregate / id-ordered (ms) |
|---|---|---|---|---|---|
| V1 S3mV1a | 3.17, 7.97 / 13.61, 14.43 | 3.780 / 13.852 | 0 / 0 | **189.0 / 216.3** | 270.9 |
| A1 S3mA1a | 1.97, 4.18 / 1.24, 1.28 | 2.789 / 1.447 | 0.843 / 0.867 | 1.39 / 5.90 | 21.1 / 365.0 |
| A1 S3mA1b | 1.92, 4.04 / 1.27, 1.29 | 2.610 / 1.528 | 0.854 / 0.844 | 1.41 / 5.53 | 22.6 / 340.5 |
| V1 S3mV1b | 3.11, 7.85 / 13.48, 14.30 | 3.767 / 13.847 | 0 / 0 | **187.3 / 212.8** | 279.0 |

| Run | Span (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| V1 S3mV1a | 364, 6505 | 7, 3.71, 230 / 232 | **115, 64.15**, 191 / 196 | 5, 2.90, 501 / 524 | **70.76** |
| A1 S3mA1a | 126, 27667 | 29, 1.31, 236 / 239 | 117, 5.31, 187 / 203 | 32, 1.44, 604 / 740 | 8.05 |
| A1 S3mA1b | 129, 28245 | 32, 1.46, 240 / 243 | 113, 5.18, 186 / 201 | 34, 1.56, 580 / 775 | 8.20 |
| V1 S3mV1b | 365, 6728 | 7, 3.60, 233 / 235 | **115, 62.38**, 192 / 196 | 5, 2.88, 569 / 652 | **68.86** |

(V1's span ends at the drain timeout, so its CPU per event is the cost of a collapsed relay, not a comparable rate.)

- **V1 collapses as step 13's I1 did.** The hot aggregate is delivered at 4.9 to 5.0 rows/s during the load and 5.2
  after it (I1: 5.9 to 6.0 and 5.7 to 5.8), 22914 and 23029 rows are left at the 300 s timeout (I1: 22604 and 23202),
  and the hot worker's claim takes 187 to 189 ms at the median (I1: 171 to 174). The backward head gate lowers the
  claim's mean over all workers (3.8 ms per call during the load against I1's 18.6 to 18.8, 13.8 in the drain against
  30.1 to 30.5) and halves PostgreSQL's CPU (115 percent of a core against 237), but not the hot worker's claim.
- I16 (step 13, the same SQL as V16) holds the same scenario: hot p50 / p99 6 / 23 ms, 318 to 321 hot rows/s, nothing
  left, 4.69 and 5.23 ms of CPU per event in all.
- A1 repeats step 13's A1: 101 to 107 hot rows/s during the load, the queue emptied 68 to 69 s after it at 249 to 254
  hot rows/s, 84 to 87 percent of the claims per aggregate.

### A hot backlog already there (S3 at 200/s, the broker paused 20 s)

| Run | Hot queue before the pause (mean) | Hot queue at its peak (oldest, ms) | Caught up after the pause (as step 13) | Hot rows drained/s while catching up | Claim ms per call while catching up | Share per aggregate, catching up / whole load | Hot p50 / p99, others p50 / p99 (ms) | Left at the end |
|---|---|---|---|---|---|---|---|---|
| V1 S3nV1a | **3130, growing** | 8419 (52763) | **never** | | 5.648 (load), 12.964 (drain) | 0 | 24199 / 94044, 57.5 / 19333 | **12661 at the 300 s timeout** |
| A1 S3nA1a | 200 | 3563 (22164) | 68.8 s, only after the writes stopped (queue 3997 at the load's end, emptied 19.6 s later) | 164 | 2.724 | 0.531 / 0.353 | 22921 / 25870, 40.7 / 19268 | 0 |
| A1 S3nA1b | 289 | 3730 (23491) | 37.7 s, during the load | 242 | 1.433 | 0.589 / 0.411 | 8602 / 24166, 41.1 / 19268 | 0 |
| V1 S3nV1b | **3017, growing** | 8235 (51667) | **never** | | 6.361 (load), 12.870 (drain) | 0 | 22774 / 92799, 57.4 / 19005 | **12372 at the 300 s timeout** |

| Run | Catching up: total CPU ms/event (PostgreSQL CPU %, ms/event) | Whole run: span (s), events | JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|---|
| V1 S3nV1a | | 394, 7159 | 7, 3.97, 234 / 236 | 114, 62.63, 164 / 219 | 4, 2.41, 476 / 560 | 69.01 |
| A1 S3nA1a | 8.85 (124, 6.10) | 108, 17807 | 30, 1.79, 237 / 241 | 104, 6.33, 138 / 157 | 30, 1.81, 731 / 888 | 9.94 |
| A1 S3nA1b | 6.98 (110, 3.66) | 89, 18019 | 36, 1.78, 241 / 251 | 85, 4.22, 135 / 156 | 35, 1.71, 685 / 888 | 7.71 |
| V1 S3nV1b | | 394, 7293 | 7, 3.82, 243 / 248 | 116, 62.75, 151 / 157 | 5, 2.54, 505 / 583 | 69.10 |

Writer 198 to 200 commits/s, write p50 / p99 2.0 to 2.4 / 3.7 to 4.5 ms in all four. The hot and others p99 of every run
is the pause itself.

- **V1 does not reach the pause in a steady state**: as I1 in step 13, 160 hot rows/s is already too much for it (hot
  queue 3017 to 3130 rows and growing before the pause, hot rows delivered at 10 to 11 per second, the hot worker's claim
  108 to 113 ms at the median), and 12372 and 12661 rows are left at the timeout.
- A1 catches up in 37.7 s once and only after the writes stopped once (step 13's A1: after the writes stopped), at 164
  to 242 hot rows/s. Step 13's I16 (V16's SQL) caught up in 20.9 s twice at 314 to 316 hot rows/s, and A16 in 7.9 and
  8.9 s.

### A snapshot held open 45 s (S2 at 400/s)

Per span, from `analyse10.py` as in step 13.

| S2 at 400/s, held span | V1 S2nV1a | A1 S2nA1a | A1 S2nA1b | V1 S2nV1b | V16 S2nV16a |
|---|---|---|---|---|---|
| Events/s received | 397 | 406 | 395 | 397 | 397 |
| Queue mean / max, oldest (ms) | 15 / 31, 188 | 17 / 41, 237 | 20 / 47, 306 | 9 / 16, 150 | **37 / 82, 571** |
| Mean latency, Little (ms); same before the hold | 36.7; 15.3 | 42.4; 15.3 | 50.7; 16.2 | 23.2; 16.2 | **93.1**; 14.7 |
| Per second p50 median, p99 median / max (ms) | 21.3, 60 / 135 | 18.4, 60 / 122 | 19.4, 77 / 230 | 15.6, 55 / 90 | 46.1, 130 / 266 |
| Claims per event, ms per call, µs per event | 1.27, 5.940, 7518 | 1.19, 6.555, 7821 | 1.21, 6.256, 7592 | 1.51, 2.586, 3902 | 0.92, 12.509, 11510 |
| Share of claims per aggregate | 0 | 0.18 | 0.17 | 0 | 0 |
| `idx_tandem_outbox_aggregate` entries per scan | 1163 | 819 | 752 | 1624 | 2740 |
| PostgreSQL CPU ms/event, `/proc` | 10.04 | 10.85 | 10.45 | 6.59 | 13.70 |
| JVM CPU %, ms/event, mem | 46, 1.15, 264 / 265 | 45, 1.11, 234 / 235 | 46, 1.16, 229 / 231 | 49, 1.23, 229 / 231 | 42, 1.06, 228 / 229 |
| PostgreSQL CPU %, ms/event, mem | 456, 11.47, 221 / 261 | 479, 11.81, 216 / 252 | 471, 11.94, 227 / 261 | 291, 7.33, 216 / 252 | 620, 15.63, 227 / 308 |
| Kafka CPU %, ms/event, mem | 50, 1.25, 591 / 625 | 51, 1.26, 869 / 923 | 49, 1.24, 792 / 996 | 48, 1.20, 973 / 995 | 44, 1.11, 582 / 602 |
| Total CPU ms/event | 13.87 | 14.18 | 14.33 | 9.75 | 17.80 |
| After the release: claim ms per call, total CPU ms/event | 0.253, 5.04 | 0.311, 6.25 | 0.271, 5.56 | 0.235, 5.02 | 0.387, 5.20 |
| Whole window p50 / p99 (ms) | 13.6 / 58.3 | 13.0 / 75.8 | 13.0 / 86.1 | 12.1 / 53.3 | 15.0 / 148.7 |

- **V1 holds the snapshot at least as well as A1**: mean latency over the hold 23 and 37 ms against 42 and 51, the oldest
  row 150 and 188 ms against 237 and 306, the whole window's p99 53 and 58 ms against 76 and 86. The two V1 runs spread
  widely (claims at 2.6 and 5.9 ms per call, PostgreSQL 7.3 and 11.5 ms of CPU per event); A1's runs sit at the top of
  that range. Step 13's I1 (the same scenario without the fallback, `CLAIM_SQL`) is inside it: 30 ms, 4.6 to 4.7 ms per
  call, 10.0 to 10.1 ms of PostgreSQL CPU per event. As in step 13, the fallback fires under the snapshot (17 to 18
  percent of the claims) and does not help.
- **V16 is the worst arm under the snapshot**, one run: mean latency 93 ms over the hold, the oldest row 571 ms, the per
  second p99 130 ms at the median, claims at 12.5 ms per call reading 2740 entries of `idx_tandem_outbox_aggregate` per
  scan (the run tail's probe adds its own scan to the gate's), 15.6 ms of PostgreSQL CPU per event against 11.5 to 11.9.

### The drain after an outage (S11, relay stopped 300 s at 200/s)

| Run | Backlog at the restart | Queue back to its baseline (harness's recovery) | Delivered/s while draining | Claim ms per call over the drain | Share per aggregate over the drain (its ms) | Slowest claim, per aggregate / id-ordered (ms) | Outage window p50 / p99 (ms) |
|---|---|---|---|---|---|---|---|
| V1 S11mV1a | 60003 | 5.96 s (6.4) | 8928 | 6.982 | 0 | 84.0 | 147718 / 297271 |
| A1 S11mA1a | 60003 | 5.92 s (6.1) | 8830 | 5.541 | 0.190 (1.155) | 14.6 / 51.0 | 147587 / 297009 |

| Run | Drain: JVM / PostgreSQL / Kafka CPU %, total CPU ms/event | Whole run (360 s): JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|
| V1 S11mV1a | 160 / 582 / 229, 1.09 | 22, 1.09, 235 / 372 | 38, 1.90, 170 / 275 | 14, 0.68, 429 / 601 | 3.66 |
| A1 S11mA1a | 224 / 576 / 298, 1.24 | 23, 1.16, 238 / 361 | 39, 1.93, 171 / 269 | 16, 0.79, 509 / 600 | 3.88 |

Writer 200 commits/s, write p50 / p99 2.9 / 4.1 ms (per second medians) in both. **A wide backlog drains the same**: 5.96
against 5.92 s, one run each, as step 13's I1 and A1 (5.9 and 6.0 s). Step 13's I16 took 7.9 s at 12.3 ms per claim.

### The ramp with 2 workers (S1)

| Run | Ceiling (lowest failing) | Writer commits/s, mean / at the top steps | Peak queue | Collapse after the writer outran the relay | Claim ms per call, whole ramp (in the collapse) | Slowest claim, per aggregate / id-ordered (ms) | Drain after the load (s) |
|---|---|---|---|---|---|---|---|
| V1 S1mV1a | 2400 (2800) | 1181 / 2022 to 2296 | 254 | none | 1.026 | 99.9 | 0.1 |
| A1 S1mA1a | 2400 (2500) | 1148 / 2076 to 2458 | 25025 | **yes**: at the 2600 step, delivered 213 then 40/s, then 558/s over 40 s | 2.859 (1082.0) | 37.9 / 3174.9 | 39.8 |

| Run | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| V1 S1mV1a | 77, 0.65, 243 / 308 | 228, 1.92, 213 / 378 | 62, 0.52, 771 / 1000 | 3.09 |
| A1 S1mA1a | 64, 0.66, 262 / 318 | 239, 2.45, 224 / 320 | 50, 0.51, 758 / 1000 | 3.61 |

One run each. A1 collapsed as step 13's A1b did (the fallback took no claim during the collapse); V1 did not, but step
13 saw the same collapse in one of two runs of I1 and A1 alike, so one run per arm does not separate them.

### Code that would go

With one statement and no adaptive switching: in `JdbcOutboxStore`, `CLAIM_SQL` (21 lines), `CLAIM_BY_AGGREGATE_SQL`
(30 with its comment), `CLAIM_RUN_BY_AGGREGATE_SQL` (21), the three property constants and the `ClaimStrategy` enum (9),
the per-worker state and its fields (5), the property parsing and the package-private constructor's three arguments
(about 6), `claimModeOf` (5) and the adaptive branch of `claimOn` with the routing (about 30): about 125 lines, plus
`AdaptiveClaim.java` (59), about 185 lines of production code. In the tests, `AdaptiveClaimTest.java` (69 lines), the
switch test and the `store(strategy)` helper in `JdbcOutboxStoreIT` (about 20), and the parameterisation over the
strategy of `JdbcOutboxStoreIT`, `MarkDoneAndClaimIT` and `RunClaimIT` (8, 9 and 37 references to `ClaimStrategy`),
which runs those claim tests once per statement and would be simplified rather than removed.

### Host noise

`XprotectService` was at 63 percent before the first run; the script waited 6 s for it. `AddressBookManager` used 89
percent of a core before S2nA1b and `AddressBookSourceSync` 10 percent before S2mV1a; neither was waited for.
`knowledgeconstructiond` never appeared. Every other check found Docker's VM and Docker's backend (10 to 100 percent of
a core). The runs took 1 h 23 min.

### What it implies (inference)

- **The backward head gate does not save a run of 1.** V1 collapses on a hot aggregate exactly as `CLAIM_SQL` without
  the fallback did (5 hot rows/s, the hot worker's claim at 190 ms): the gate's direction changes what each candidate
  costs, not how many candidates the hot worker's claim visits. In id order, every PENDING row of the hot chain in the
  worker's buckets comes before the other aggregates' heads and is tested and rejected, so the claim grows with the
  chain, the chain grows because one hot row goes out per cycle, and the loop runs away. A run of 16 escapes it only
  because each cycle takes up to 16 hot rows, so the chain never grows past a few hundred rows.
- **So at a run of 1 the adaptive claim cannot go, whichever statement claims.** The variant is not worth keeping
  either: it costs 7 to 13 percent more per claim in S2 and changes nothing elsewhere that the arms can tell apart.
- **One statement and no switching is reachable only with a run longer than 1 as the default** (I16/V16), which is a
  decision of its own (a crash may deliver up to 16 rows of an aggregate again, against 1). Against today's default
  (A1), what that configuration measured: S2 the same (p99 52.3 ms, 0.117 ms per claim, 4.17 ms of CPU per event);
  S3 harsh far better (hot p50 / p99 6 / 23 ms against 36 to 40 s / 54 s, nothing queued against 17 200 rows, 4.7 to
  5.2 ms of CPU per event against 8.1 to 8.2); a hot backlog caught up in 21 s against 38 s or only after the writes
  stop (but 2.4 times slower than A16's 8 to 9 s); a wide drain 2 s slower (7.9 against 5.9 s); and the worst arm under
  a held snapshot in S2 (93 ms of mean latency over the hold against 42 to 51, 15.6 against 11.8 to 11.9 ms of
  PostgreSQL CPU per event, one run). Deleting the adaptive claim and its statements would then remove about 185 lines
  of production code and about 90 of tests.

## The run length of the one claim statement (step 15)

The question: with the adaptive claim off and one claim statement (`tandem.spike.claim=by-id`, every claim
`CLAIM_RUN_SQL`), what is the shortest run length (`tandem.spike.claimRun`) that keeps what a run of 16 measured? The
run length is also the crash duplicate bound per aggregate.

Arms R4, R8, R10 and R16: this tree's build as it is (no rebuild: its build is newer than every source change),
`tandem.spike.claim=by-id`, `tandem.spike.claimRun` 4, 8, 10 or 16, the generator on `UPDATE ... RETURNING`. R16 runs
the same SQL as step 13's I16. `run-step15.sh`, 2026-11-18 06:56 to 08:30, one session, Gradle daemons stopped first.
Scenarios, in the order run:

- **S3 harsh**, 400/s for 60 s, 80 percent on one aggregate: R4 R8 R10 R16 R16 R10 R8 R4 (S3rR4a to S3rR4b).
- **A hot backlog already there** (step 13's `pause13.sh`: S3 at 200/s for 90 s, the broker paused 20 s from 20 s into
  the window): R4 R8 R10 R16 R16 R10 R8 R4 (S3sR4a to S3sR4b).
- **S2**, 400/s for 120 s: R4 R8 R10 R16 (S2rR4a to S2rR16a).
- **A snapshot held 45 s** in S2 at 400/s (`hold10.sh`, every run a `run-diag13.sh` run): R16 R10 R8 R4 (S2sR16a to
  S2sR4a), the reverse of S2's order.

`analyse13.py` prints the figures of S2 and S3 (`runs/step15_analyse13.txt`), `analyse10.py` those of the held runs
(`runs/<label>_analyse10.txt`), `summarise.py` the rows of `summary.tsv` (the hot rows delivered per second and the
mean effective run length). CPU and memory come from `<label>_resources.csv` (`docker stats`): **the harness JVM holds
the relay and the load generator together**; CPU in percent of one core and ms per event received over the span named,
memory mean / max in MB. Duplicates, loss and ordering violations: 0 in all 24 runs (in the runs that timed out, the
rows not delivered are the rows still queued).

### S3 harsh, 400/s for 60 s

| Run | Writer commits/s, write p50 / p99 (ms) | Hot rows delivered/s during the load | Hot p50 / p99 (ms), delivered in the window | Others p50 / p99 (ms) | Peak queue | Left at the end (emptied after) | Hot drain after the load (rows/s) |
|---|---|---|---|---|---|---|---|
| R4 S3rR4a | 249, 70.1 / 665.1 | **7.5** | 30409 / 70255, 464 | 43.5 / 912.9 | 14300 | **12044 at the 300 s timeout** | 7.5 |
| R8 S3rR8a | 230, 78.1 / 725.0 | **18.8** | 22266 / 61047, 1160 | 42.7 / 811.0 | 11523 | **3787 at the 300 s timeout** | 26.4 |
| R10 S3rR10a | 239, 74.6 / 684.0 | **28.8** | 19186 / 56033, 1790 | 44.9 / 561.7 | 11103 | 0 (136.7 s) | 79.4 |
| R16 S3rR16a | 395, 2.1 / 261.8 | 317.6 | 6 / 23, 19018 | 17.9 / 109.4 | 250 | 0 (0.1 s) | |
| R16 S3rR16b | 397, 2.1 / 223.5 | 316.9 | 6 / 22, 18971 | 17.3 / 105.6 | 292 | 0 (0.1 s) | |
| R10 S3rR10b | 388, 2.7 / 213.4 | **54.7** | 16892 / 53379, 3440 | 35.6 / 393.5 | 17592 | 0 (261.6 s) | 66.1 |
| R8 S3rR8b | 393, 1.9 / 17.1 | **45.3** | 21627 / 58622, 2824 | 29.1 / 279.0 | 19063 | **8559 at the 300 s timeout** | 35.5 |
| R4 S3rR4b | 394, 2.0 / 7.6 | **17.5** | 30179 / 70124, 1076 | 31.2 / 365.8 | 22748 | **15556 at the 300 s timeout** | 24.2 |

| Run | Claims, transactions per event, load / drain | Claim ms per call, load / drain | Mean effective run of the hot aggregate, load / drain | Slowest claim (ms) |
|---|---|---|---|---|
| R4 S3rR4a | 2.81, 7.16 / 9.37, 9.74 | 10.680 / 13.849 | 4.00 / 4.00 | 974.4 |
| R8 S3rR8a | 2.41, 6.01 / 2.78, 2.91 | 9.780 / 13.170 | 8.00 / 8.00 | 707.8 |
| R10 S3rR10a | 2.01, 5.14 / 1.06, 1.12 | 12.288 / 11.545 | 10.00 / 10.00 | 572.3 |
| R16 S3rR16a | 1.13, 2.14 / | 0.214 / | 1.98 / | 16.1 |
| R16 S3rR16b | 1.15, 2.15 / | 0.168 / | 1.91 / | 47.6 |
| R10 S3rR10b | 1.74, 4.84 / 1.19, 1.25 | 11.658 / 11.855 | 10.00 / 10.00 | 467.8 |
| R8 S3rR8b | 2.13, 5.41 / 2.12, 2.21 | 5.239 / 12.811 | 8.00 / 8.00 | 247.3 |
| R4 S3rR4b | 2.60, 6.74 / 2.99, 3.17 | 5.648 / 13.251 | 4.00 / 4.00 | 301.5 |

| Run | Span (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| R4 S3rR4a | 364, 5760 | 16, 10.05, 238 / 248 | **172, 108.44**, 224 / 230 | 13, 7.95, 465 / 482 | **126.45** |
| R8 S3rR8a | 364, 11861 | 19, 5.97, 236 / 242 | **169, 51.77**, 177 / 184 | 19, 5.78, 446 / 526 | **63.52** |
| R10 S3rR10a | 195, 15307 | 31, 3.97, 223 / 226 | 214, 27.26, 183 / 189 | 24, 3.06, 464 / 650 | 34.29 |
| R16 S3rR16a | 59, 23380 | 55, 1.40, 231 / 238 | 109, 2.75, 200 / 226 | 70, 1.77, 837 / 958 | 5.91 |
| R16 S3rR16b | 59, 23471 | 53, 1.32, 233 / 235 | 92, 2.30, 197 / 223 | 58, 1.45, 705 / 1000 | 5.07 |
| R10 S3rR10b | 320, 25079 | 11, 1.44, 229 / 234 | 148, 18.92, 208 / 279 | 12, 1.50, 621 / 640 | 21.86 |
| R8 S3rR8b | 364, 18270 | 8, 1.52, 229 / 234 | **119, 23.69**, 203 / 208 | 7, 1.43, 548 / 605 | **26.64** |
| R4 S3rR4b | 364, 13178 | 8, 2.27, 244 / 249 | **122, 33.72**, 196 / 258 | 6, 1.72, 474 / 512 | **37.71** |

(A span that ends at the drain timeout gives the CPU of a collapsed relay, not a comparable rate.)

- **Only R16 holds the hot aggregate.** R16 repeats step 13's I16 (hot p50 / p99 6 / 22 to 23 ms, 317 to 318 hot rows/s,
  nothing left, 5.1 to 5.9 ms of CPU per event). R4, R8 and R10 fall behind in both runs: 7.5 to 54.7 hot rows/s against
  about 320 written, the queue at 11 100 to 22 700 rows when the load stops; R4 and R8 still hold 3 800 to 15 600 rows
  at the 300 s timeout, R10 empties 137 and 262 s after the load.
- **A run that falls behind stays behind**: the hot worker takes its full run on every claim (mean effective run 4.00,
  8.00, 10.00, load and drain alike) while each claim costs 5 to 14 ms per call over all workers, against 0.17 to 0.21
  for R16, whose mean effective run stays at 1.9 to 2.0. The hot drain rate after the load grows with the run length
  (R4 7.5 to 24, R8 26 to 36, R10 66 to 79 rows/s), far below R16's 317 during the load.
- The writer of the first three runs (S3rR4a, S3rR8a, S3rR10a) ran at 230 to 249 commits/s with a write p99 of 665 to
  725 ms, on a host busy with `com.microsoft.autoupdate.helper` (see Host noise). The second run of every arm had its
  writer at 388 to 394 commits/s and falls behind just the same, so the verdict does not rest on the noisy runs; their
  CPU per event does.

### A hot backlog already there (S3 at 200/s, the broker paused 20 s)

| Run | Hot queue before the pause (mean) | Hot queue at its peak (oldest, ms) | Caught up after the pause | Hot rows drained/s while catching up | Claim ms per call while catching up | Mean effective run of the hot aggregate, load / drain | Queue at the load's end (emptied after) | Hot p50 / p99, others p50 / p99 (ms) |
|---|---|---|---|---|---|---|---|---|
| R4 S3sR4a | 1.8 | 3705 (23106) | **138.8 s, after the writes stopped** | 81 | 7.055 | 1.99 / 4.00 | 8539 (88.6 s) | 14 / 52036, 53.2 / 19251 |
| R8 S3sR8a | 1.9 | 3623 (22407) | **109.4 s, after the writes stopped** | 103 | 6.563 | 2.74 / 8.00 | 7051 (59.1 s) | 22446 / 43319, 51.7 / 19153 |
| R10 S3sR10a | 1.9 | 3373 (21366) | **77.6 s, after the writes stopped** | 143 | 5.606 | 3.22 / 10.00 | 5059 (27.2 s) | 22381 / 31883, 52.5 / 19350 |
| R16 S3sR16a | 1.6 | 3206 (20185) | 18.9 s, during the load | 329 | 3.684 | 2.36 / | 3 (0.1 s) | 13 / 20152, 46.7 / 19104 |
| R16 S3sR16b | 1.7 | 3268 (20466) | 21.9 s, during the load | 307 | 5.683 | 2.57 / | 4 (0.1 s) | 16 / 20349, 45.8 / 19153 |
| R10 S3sR10b | 2.2 | 3444 (21487) | **79.8 s, after the writes stopped** | 141 | 5.778 | 3.24 / 10.00 | 5309 (29.5 s) | 22266 / 33079, 53.1 / 19186 |
| R8 S3sR8b | 1.5 | 3617 (22570) | **107.9 s, after the writes stopped** | 104 | 6.506 | 2.70 / 8.00 | 7057 (57.9 s) | 22397 / 43450, 54.0 / 19268 |
| R4 S3sR4b | 2.1 | 3657 (22709) | **133.7 s, after the writes stopped** | 84 | 6.946 | 2.06 / 4.00 | 8305 (84.1 s) | 16 / 50692, 53.5 / 19169 |

| Run | Catching up: total CPU ms/event (PostgreSQL CPU %, ms/event) | Whole run: span (s), events | JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|---|
| R4 S3sR4a | 14.17 (114, 11.59) | 178, 17694 | 17, 1.74, 235 / 238 | 101, 10.19, 150 / 181 | 17, 1.73, 548 / 745 | 13.65 |
| R8 S3sR8a | 11.51 (117, 9.19) | 149, 17758 | 19, 1.55, 230 / 233 | 100, 8.41, 151 / 168 | 19, 1.56, 791 / 1022 | 11.52 |
| R10 S3sR10a | 9.74 (124, 6.96) | 117, 17871 | 25, 1.66, 223 / 230 | 102, 6.67, 149 / 218 | 26, 1.70, 654 / 1005 | 10.03 |
| R16 S3sR16a | 5.44 (122, 2.96) | 90, 18000 | 32, 1.62, 234 / 246 | 59, 2.95, 142 / 180 | 32, 1.60, 522 / 706 | 6.17 |
| R16 S3sR16b | 7.32 (151, 3.97) | 89, 17801 | 34, 1.70, 237 / 245 | 71, 3.57, 142 / 166 | 45, 2.24, 596 / 915 | 7.52 |
| R10 S3sR10b | 9.71 (126, 7.39) | 118, 17459 | 24, 1.61, 236 / 241 | 102, 6.89, 149 / 182 | 26, 1.74, 767 / 1013 | 10.24 |
| R8 S3sR8b | 12.44 (120, 9.64) | 146, 17291 | 21, 1.73, 231 / 243 | 101, 8.54, 151 / 183 | 23, 1.93, 546 / 638 | 12.20 |
| R4 S3sR4b | 13.30 (114, 10.93) | 173, 17777 | 18, 1.72, 228 / 240 | 100, 9.73, 147 / 162 | 17, 1.61, 567 / 602 | 13.06 |

Writer 198 to 200 commits/s, write p50 / p99 2.2 to 2.3 / 4.0 to 5.4 ms in all eight. The hot and others p99 of every run
is the pause itself; the hot p50 counts only the rows delivered inside the window, so R4's 14 to 16 ms is the rows
before the pause.

- **R16 catches up during the load, as step 13's I16 did**: 18.9 and 21.9 s after the broker returns (I16: 20.9 s
  twice), at 307 to 329 hot rows/s.
- **R4, R8 and R10 catch up only after the writes stop**, in both runs: the hot aggregate is delivered at 81 to 143
  rows/s while 160 are written, so the queue keeps growing until the load ends (5 100 to 8 500 rows), then empties in
  27 to 89 s. The time to catch up falls with the run length (R4 134 to 139 s, R8 108 to 109, R10 78 to 80) but none
  comes near R16.
- CPU per event falls with the run length too: 13.1 to 13.7 ms in all for R4, 11.5 to 12.2 for R8, 10.0 to 10.2 for R10,
  6.2 to 7.5 for R16, almost all of the difference in PostgreSQL (9.7 to 10.2 ms against 3.0 to 3.6).

### S2, 400/s for 120 s

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Peak queue | Claims, transactions per event | Claim ms per call (µs per event) | Slowest claim (ms) |
|---|---|---|---|---|---|---|
| R4 S2rR4a | 400, 2.2 / 6.1 | 10.0 / 32.2 / 51.9 | 18 | 1.81, 2.82 | 0.115 (208) | 17.5 |
| R8 S2rR8a | 399, 2.4 / 16.0 | 10.0 / 33.4 / 54.2 | 21 | 1.79, 2.82 | 0.134 (240) | 23.0 |
| R10 S2rR10a | 400, 2.4 / 6.7 | 9.9 / 33.3 / 52.7 | 25 | 1.84, 2.86 | 0.127 (233) | 15.3 |
| R16 S2rR16a | 400, 2.5 / 7.0 | 9.9 / 32.4 / 51.3 | 30 | 1.82, 2.83 | 0.138 (251) | 8.6 |

| Run | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|
| R4 S2rR4a | 44, 1.09, 233 / 236 | 87, 2.17, 191 / 237 | 43, 1.08, 671 / 794 | 4.34 |
| R8 S2rR8a | 46, 1.16, 236 / 244 | 100, 2.50, 198 / 250 | 47, 1.17, 836 / 989 | 4.83 |
| R10 S2rR10a | 47, 1.17, 240 / 241 | 94, 2.35, 197 / 253 | 54, 1.34, 758 / 913 | 4.86 |
| R16 S2rR16a | 50, 1.24, 235 / 241 | 99, 2.47, 193 / 242 | 53, 1.32, 794 / 886 | 5.02 |

**The common case does not separate the run lengths**, one run each: p99 51.3 to 54.2 ms, claims and transactions per
event the same, the claim at 0.115 to 0.138 ms per call (step 13's I16: 0.117), 4.3 to 5.0 ms of CPU per event. The
spread follows the order the runs were made in (R4 first) as much as the run length, and the effective run is 1.00 in
every arm: S2 never has two rows of one aggregate to claim together.

### A snapshot held open 45 s (S2 at 400/s)

Per span, from `analyse10.py`, one run each, in the order R16 R10 R8 R4.

| S2 at 400/s, held span | R16 S2sR16a | R10 S2sR10a | R8 S2sR8a | R4 S2sR4a |
|---|---|---|---|---|
| Events/s received | 396 | 403 | 396 | 397 |
| Queue mean / max, oldest (ms) | 36 / 80, 502 | 33 / 119, 659 | 21 / 41, 290 | 15 / 29, 195 |
| Mean latency, Little (ms); same before the hold | **90.4**; 16.6 | **82.0**; 17.2 | 52.7; 14.9 | 36.7; 15.5 |
| Per second p50 median, p99 median / max (ms) | 46.7, 137 / 324 | 39.7, 116 / 318 | 31.4, 106 / 206 | 23.1, 78 / 138 |
| Claims per event, ms per call, µs per event | 0.93, 12.338, 11446 | 0.96, 10.675, 10301 | 1.15, 7.486, 8642 | 1.30, 5.209, 6770 |
| `idx_tandem_outbox_aggregate` entries per scan | 2756 | 2165 | 2878 | 1931 |
| PostgreSQL CPU ms/event, `/proc` | 13.80 | 13.36 | 11.22 | 9.31 |
| JVM CPU %, ms/event, mem | 45, 1.12, 250 / 253 | 48, 1.18, 241 / 246 | 45, 1.13, 240 / 241 | 46, 1.17, 239 / 240 |
| PostgreSQL CPU %, ms/event, mem | 583, 14.70, 228 / 285 | 591, 14.65, 224 / 263 | 516, 13.02, 226 / 258 | 437, 11.01, 218 / 252 |
| Kafka CPU %, ms/event, mem | 47, 1.18, 903 / 1009 | 48, 1.20, 577 / 601 | 52, 1.32, 615 / 633 | 51, 1.27, 778 / 781 |
| Total CPU ms/event | 17.01 | 17.03 | 15.48 | 13.45 |
| After the release: claim ms per call, total CPU ms/event | 1.163, 7.07 | 0.713, 8.47 | 0.368, 5.34 | 0.443, 6.99 |
| Whole window p50 / p99 (ms); write p50 / p99 | 15.5 / 157.6; 3.4 / 13.0 | 17.8 / 152.4; 3.4 / 39.2 | 14.5 / 101.9; 2.9 / 8.5 | 14.1 / 77.5; 3.1 / 19.4 |

- **Under a held snapshot the cost grows with the run length**: mean latency over the hold 37, 53, 82 and 90 ms for R4,
  R8, R10 and R16, the claim 5.2, 7.5, 10.7 and 12.3 ms per call, PostgreSQL 9.3 to 13.8 ms of CPU per event. R16
  repeats step 14's V16 (93 ms, 12.5 ms per call); R4 sits with step 14's V1 (23 and 37 ms). One run each, and the
  order of the runs is the order of the run lengths, so drift is not ruled out; the agreement of R16 and R4 with step
  14's runs of the same SQL makes it unlikely to be all of it.

### Host noise

Before the first run `syspolicyd` used a full core and `com.microsoft.autoupdate.helper` 41 to 245 percent (before
S3rR4a and S3rR8a); neither is in the script's wait list, and the writer of the first three S3 harsh runs is slow (see
above). `XprotectService` was at 84 percent before the first run (waited 6 s). `spotlightknowledged` used a full core
before S3rR4b, six of the eight backlog runs (all but S3sR8a and S3sR10a), S2rR4a and S2rR8a: the script waited its 60
s each time, then ran with it busy. `knowledgeconstructiond` reached 31 percent once (before S3sR10a) and was stopped.
`AddressBookManager` used 136 percent of a core before S2sR16a. The runs took 1 h 34 min, 19 min over the plan, because
five S3 harsh runs ran to the 300 s drain timeout.

### What it implies (inference)

- **16 is the shortest run length measured that keeps the hot aggregate.** Neither 4, 8 nor 10 holds S3 harsh (two runs
  each, every one behind by 11 000 to 23 000 rows at the load's end) nor catches a hot backlog up while it is still
  written (two runs each, 78 to 139 s and only once the writes stop, against 19 to 22 s for 16). S2 does not separate
  them. The duplicate bound stays 16 rows per aggregate after a crash.
- **The run length is headroom, not the run taken.** While R16 keeps up its effective run is about 2; what matters is
  how many rows one cycle can take once the hot chain has grown. The claim's cost grows with the chain (step 14), so
  below some run length one slow cycle lets the chain grow faster than a cycle drains it, and the relay cannot come
  back while the writes go on: with 320 hot rows/s that happens at 10 and not at 16. A length between 10 and 16 was not
  measured, and the threshold moves with the hot rate, so a shorter default would trade a duplicate bound a few rows
  lower for a hot rate the relay sustains that is lower too.
- The price of 16 is the held snapshot (mean latency over the hold 90 ms against 37 for 4, one run each) and a claim
  a few percent dearer in S2 (0.138 against 0.115 ms per call, one run each, within step 14's spread). Neither is the
  hot load's order of magnitude.

## Longer runs: 24 and 32 (step 16)

The question: does a run length above 16 hold the hot aggregate as well or better, and what does it cost? Arms R16,
R24 and R32: the same build and properties as step 15 (`tandem.spike.claim=by-id`, `tandem.spike.claimRun` 16, 24 or
32, the generator on `UPDATE ... RETURNING`), R16 as the same session's reference. `run-step15.sh` phases A6, P6, S6 and
H6, 2026-11-18 08:56 to 09:34, one session, Gradle daemons stopped first; since this step the script also waits for
`syspolicyd` and `com.microsoft.autoupdate.helper`. Scenarios, in the order run (labels end in 6):

- **S3 harsh**, 400/s for 60 s: R16 R24 R32 R32 R24 R16 (S3rR16a6 to S3rR16b6).
- **A hot backlog already there** (S3 at 200/s, the broker paused 20 s): R16 R24 R32 R32 R24 R16 (S3sR16a6 to
  S3sR16b6).
- **S2**, 400/s for 120 s: R16 R24 R32 (S2rR16a6 to S2rR32a6).
- **A snapshot held 45 s** in S2 at 400/s: R24 R16 R32 (S2sR24a6 to S2sR32a6), an order not monotone in the run length.

Analysed as step 15 (`runs/step16_analyse13.txt`, `runs/<label>_analyse10.txt`, rows of `summary.tsv`); CPU and memory
as there (**the harness JVM holds the relay and the load generator together**). Duplicates, loss and ordering
violations: 0 in all 18 runs.

### S3 harsh, 400/s for 60 s

| Run | Writer commits/s, write p50 / p99 (ms) | Hot rows delivered/s during the load | Hot p50 / p99 (ms) | Others p50 / p99 (ms) | Peak queue, at the load's end | Claims, transactions per event | Claim ms per call | Mean effective run, hot / all |
|---|---|---|---|---|---|---|---|---|
| R16 S3rR16a6 | 394, 2.2 / 253.2 | 315.2 | 6 / 24 | 17.6 / 108.2 | 230, 12 | 1.13, 2.14 | 0.205 | 1.98 / 1.85 |
| R24 S3rR24a6 | 396, 2.3 / 216.7 | 316.1 | 6 / 24 | 17.4 / 104.8 | 186, 5 | 1.14, 2.15 | 0.179 | 1.95 / 1.82 |
| R32 S3rR32a6 | 391, 2.5 / 297.2 | 314.6 | 7 / 28 | 18.6 / 106.8 | 177, 4 | 1.10, 2.11 | 0.209 | 2.08 / 1.91 |
| R32 S3rR32b6 | 396, 2.3 / 246.4 | 315.1 | 6 / 23 | 18.2 / 106.0 | 171, 4 | 1.14, 2.14 | 0.175 | 1.96 / 1.83 |
| R24 S3rR24b6 | 394, 2.3 / 262.4 | 316.6 | 7 / 25 | 17.9 / 107.8 | 202, 7 | 1.10, 2.12 | 0.213 | 2.04 / 1.88 |
| R16 S3rR16b6 | **324, 4.2 / 583.2** | 259.5 | 11 / 59 | 21.8 / 114.8 | 262, 16 | 1.10, 2.10 | 0.451 | 2.62 / 2.23 |

| Run | Span (s), events | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|
| R16 S3rR16a6 | 59, 23307 | 51, 1.28, 246 / 246 | 99, 2.51, 250 / 329 | 67, 1.68, 928 / 1052 | 5.48 |
| R24 S3rR24a6 | 59, 23403 | 56, 1.41, 239 / 243 | 89, 2.24, 197 / 222 | 69, 1.74, 679 / 996 | 5.39 |
| R32 S3rR32a6 | 59, 23151 | 59, 1.49, 256 / 261 | 112, 2.86, 194 / 226 | 68, 1.72, 638 / 895 | 6.08 |
| R32 S3rR32b6 | 59, 23404 | 53, 1.35, 245 / 246 | 104, 2.62, 189 / 220 | 75, 1.89, 728 / 1012 | 5.86 |
| R24 S3rR24b6 | 60, 23709 | 55, 1.40, 238 / 242 | 104, 2.63, 191 / 222 | 74, 1.88, 671 / 1005 | 5.91 |
| R16 S3rR16b6 | 59, 19084 | 67, 2.07, 244 / 259 | 186, 5.74, 189 / 219 | 88, 2.73, 855 / 1010 | 10.54 |

**All three hold, and 24 and 32 are indistinguishable from 16.** Every run keeps up with the hot aggregate (nothing
left, the queue emptied 0.1 to 0.2 s after the load), the effective run stays at about 2 whatever the bound, claims at
0.18 to 0.21 ms per call. S3rR16b6 is the exception in the writer, not in the relay: its writer ran at 324 commits/s
with a write p99 of 583 ms (the host check before it found nothing busy), and everything per event follows from that
slower, burstier load; it still left nothing queued.

### A hot backlog already there (S3 at 200/s, the broker paused 20 s)

| Run | Hot queue at its peak (oldest, ms) | Caught up after the pause | Hot rows drained/s while catching up | Claim ms per call while catching up | Mean effective run, hot / all | Hot p50 / p99, others p50 / p99 (ms) | Catching up: total CPU ms/event (PostgreSQL CPU %, ms/event) |
|---|---|---|---|---|---|---|---|
| R16 S3sR16a6 | 3193 (20243) | 17.9 s | 336 | 4.538 | 2.39 / 1.77 | 13 / 20185, 44.8 / 19251 | 6.16 (144, 3.40) |
| R24 S3sR24a6 | 3258 (20080) | 12.9 s | 413 | 3.721 | 2.26 / 1.72 | 12 / 20152, 42.4 / 19055 | 5.82 (140, 2.73) |
| R32 S3sR32a6 | 3202 (20139) | **9.9 s** | 487 | 4.781 | 2.16 / 1.67 | 11 / 19857, 46.4 / 19186 | 6.25 (171, 2.83) |
| R32 S3sR32b6 | 3190 (20081) | **9.6 s** | 493 | 4.839 | 2.18 / 1.69 | 11 / 19939, 44.8 / 19333 | 5.29 (142, 2.29) |
| R24 S3sR24b6 | 3216 (20078) | 11.8 s | 438 | 5.702 | 2.20 / 1.69 | 12 / 20038, 44.4 / 19169 | 6.47 (161, 2.99) |
| R16 S3sR16b6 | 3292 (20552) | 20.8 s | 315 | 5.321 | 2.52 / 1.81 | 15 / 20414, 45.6 / 19333 | 7.08 (151, 3.85) |

| Run | Whole run: span (s), events | JVM CPU %, ms/event, mem | PostgreSQL | Kafka | Total |
|---|---|---|---|---|---|
| R16 S3sR16a6 | 89, 17800 | 34, 1.70, 231 / 235 | 63, 3.16, 141 / 163 | 32, 1.61, 686 / 1012 | 6.47 |
| R24 S3sR24a6 | 89, 17800 | 35, 1.75, 237 / 246 | 59, 2.92, 143 / 161 | 36, 1.80, 684 / 937 | 6.47 |
| R32 S3sR32a6 | 89, 17802 | 36, 1.80, 239 / 255 | 58, 2.88, 143 / 160 | 40, 2.02, 510 / 632 | 6.70 |
| R32 S3sR32b6 | 89, 17801 | 36, 1.82, 241 / 247 | 55, 2.75, 142 / 157 | 33, 1.64, 485 / 536 | 6.20 |
| R24 S3sR24b6 | 90, 17998 | 37, 1.84, 242 / 261 | 61, 3.05, 142 / 158 | 40, 1.99, 674 / 830 | 6.88 |
| R16 S3sR16b6 | 89, 17801 | 36, 1.82, 235 / 240 | 68, 3.42, 146 / 175 | 33, 1.64, 535 / 795 | 6.88 |

Writer 200 commits/s, write p50 / p99 2.3 to 2.4 / 4.3 to 7.1 ms in all six; every run catches up during the load and
ends with 1 to 6 rows queued. **The catch-up shortens with the run length**: R16 17.9 and 20.8 s (step 15: 18.9 and
21.9), R24 11.8 and 12.9 s, R32 9.6 and 9.9 s, at 315 to 336, 413 to 438 and 487 to 493 hot rows/s. CPU per event over
the catch-up and the whole run does not separate the arms (5.3 to 7.1 and 6.2 to 6.9 ms).

### S2, 400/s for 120 s

| Run | Writer commits/s, write p50 / p99 (ms) | p50 / p95 / p99 (ms) | Peak queue | Claims, transactions per event | Claim ms per call (µs per event) | JVM CPU %, ms/event, mem | PostgreSQL CPU %, ms/event, mem | Kafka CPU %, ms/event, mem | Total CPU ms/event |
|---|---|---|---|---|---|---|---|---|---|
| R16 S2rR16a6 | 400, 2.4 / 17.7 | 10.2 / 33.8 / 55.6 | 21 | 1.76, 2.78 | 0.159 (280) | 45, 1.12, 238 / 239 | 93, 2.32, 200 / 311 | 45, 1.13, 843 / 1006 | 4.58 |
| R24 S2rR24a6 | 400, 2.5 / 16.2 | 10.1 / 33.3 / 52.7 | 18 | 1.78, 2.80 | 0.147 (262) | 47, 1.17, 232 / 238 | 98, 2.46, 202 / 253 | 48, 1.20, 766 / 1002 | 4.83 |
| R32 S2rR32a6 | 400, 2.3 / 11.4 | 10.1 / 32.6 / 52.1 | 35 | 1.78, 2.80 | 0.169 (302) | 44, 1.11, 233 / 245 | 96, 2.39, 198 / 249 | 47, 1.17, 889 / 1010 | 4.67 |

One run each: no difference (p99 52.1 to 55.6 ms, claims 0.147 to 0.169 ms per call, 4.6 to 4.8 ms of CPU per event).

### A snapshot held open 45 s (S2 at 400/s)

| S2 at 400/s, held span | R24 S2sR24a6 | R16 S2sR16a6 | R32 S2sR32a6 |
|---|---|---|---|
| Queue mean / max, oldest (ms) | 45 / 103, 724 | 38 / 98, 524 | 52 / 110, 820 |
| Mean latency, Little (ms); same before the hold | **112.6**; 16.6 | 94.1; 14.2 | **130.8**; 15.0 |
| Per second p50 median, p99 median / max (ms) | 49.3, 168 / 354 | 43.5, 135 / 384 | 58.0, 199 / 353 |
| Claims per event, ms per call | 0.89, 13.402 | 0.94, 12.142 | 0.82, 14.999 |
| `idx_tandem_outbox_aggregate` entries per scan | 2992 | 2737 | 3193 |
| PostgreSQL CPU ms/event, `/proc` | 14.34 | 14.12 | 14.44 |
| JVM CPU %, ms/event, mem | 40, 1.00, 239 / 239 | 41, 1.05, 239 / 240 | 42, 1.03, 224 / 224 |
| PostgreSQL CPU %, ms/event, mem | 632, 15.95, 220 / 253 | 616, 15.53, 222 / 256 | 644, 15.88, 226 / 258 |
| Kafka CPU %, ms/event, mem | 44, 1.11, 634 / 782 | 46, 1.15, 978 / 1000 | 46, 1.13, 958 / 1000 |
| Total CPU ms/event | 18.06 | 17.73 | 18.04 |
| After the release: claim ms per call, total CPU ms/event | 0.362, 5.59 | 0.361, 5.24 | 0.371, 4.85 |
| Whole window p50 / p99 (ms); write p50 / p99 | 14.9 / 195.5; 2.9 / 10.0 | 14.9 / 154.1; 2.9 / 9.5 | 14.9 / 217.0; 2.9 / 10.2 |

**The held snapshot costs more with a longer run**, and the order of the runs (R24 first) rules out drift as the cause
of the order: mean latency over the hold 94, 113 and 131 ms for 16, 24 and 32 (step 15's R16: 90), the claim 12.1, 13.4
and 15.0 ms per call, the whole window's p99 154, 196 and 217 ms. PostgreSQL CPU per event barely moves (14.1 to 14.4
ms). One run each.

### Host noise

Every host check found only Docker's VM and Docker's backend, the Claude app and Activity Monitor; nothing was waited
for or stopped. S3rR16b6's slow writer has no cause in the checks. The runs took 38 min.

### What it implies (inference)

- **24 and 32 hold S3 harsh exactly as 16 does** (two runs each, about 316 hot rows/s, nothing queued, the effective
  run about 2) and **catch a hot backlog up faster**: 12 to 13 s for 24 and 10 s for 32 against 18 to 22 s for 16, which
  is the headroom step 15 found the run length to be.
- **The price** is a larger crash duplicate bound (24 or 32 rows per aggregate against 16) and a dearer held snapshot
  (mean latency over the hold 113 and 131 ms against 94, the whole window's p99 196 and 217 against 154, one run each).
  S2 does not separate them.
- So the choice is between catch-up speed after a hot backlog and the duplicate bound plus behaviour under a long-held
  snapshot; on hot load itself, 16 is already enough at 320 hot rows/s.

## What now limits the hot aggregate

Over B's drain the time is: claim and commit 57 to 59%, send to ack 21 to 22%, mark DONE 20 to 21%, nothing asleep.
The rate is the round trips of one serial cycle: one transaction of two statements and one Kafka ack, about 4 ms.
Within the claims, the adaptive claim's once-a-second retry of the id-ordered claim (200 to 330 ms over the hot
chain) is 13 to 15% of the drain; R takes it to 1.4 to 3.3%. Going faster with one row of an aggregate in flight means trimming those round
trips; beyond that it takes several rows of one aggregate in flight.

The relay now ships with neither the adaptive claim nor a run of one: one claim statement with a run length of 16 by
default (steps 14 to 16), which keeps up with S3 harsh's 320 hot rows/s. The figures above describe the cycle of one
row per aggregate.

## Findings

- **The writer's rate varies with how busy the hot aggregate's row is, in both arms.** The harness serialises
  writers of one aggregate on its `bench_aggregate` row (`SELECT ... FOR UPDATE`), so 80 percent of S3's writes queue
  on one row, each holding it through its commit. Sampled during a B run, the writers wait on that row's lock
  (`Lock:tuple`, `Lock:transactionid`) while every statement is fast (the outbox insert 0.13 ms). Commits per second
  during the load: A 388, 324, 376, 333; B 292, 352; single switches 320 to 331, except no reclaim after partial,
  393. WAL fsync time per sync follows the same split: 0.47 to 0.53 ms in the runs whose writer kept up, 0.60 to 0.73
  ms in the others, A runs included. B commits a write transaction on the hot aggregate every 4 ms, so it is likely to
  push the writer towards the slow side, but the spread between A runs is as large as between arms: two runs per arm
  do not show an effect of B on the writer, nor rule one out.
- **Cold latency** in S3 has a higher p99 with B in the step 3 runs (244 and 558 ms against 124 and 226; 292 and
  298 with wake on completion or done and claim alone), and 156 and 166 ms in step 4's B runs, whose writer kept up
  (381 and 382 commits/s); K's are 202 and 196 ms. No A run shares that session, and the cause was not measured; the
  cold rows of the hot worker's buckets share a worker that now runs 6 times as many cycles.
- **S2 p99** is higher with B in all five B runs (58 to 68 ms against A's 53 to 57), for the reason given in "The
  idle backoff after an ack"; K removes it.

## How it was run

cdc-outbox harness (`~/Workspaces/cdc-outbox/benchmark/run-arm.sh tandem`, unchanged) against this working tree's
`tandem-benchmark` distribution: in-process relay, polling, 8 workers, batch 100, 256 buckets, poll floor 10 ms,
PostgreSQL 17 with `pg_stat_statements` preloaded, Kafka 7.6.1 single broker. `run-one.sh` runs one scenario with the
spike's switches in `JAVA_TOOL_OPTIONS` and cycle timing on in every run (both arms carry the same instrumentation;
per-row CSV in `runs/<label>-cycle/`), with `pgss-sampler.sh` reading the claims every 5 s.

The raw outputs of the runs (`runs/`, `step1-runs/`, about 175 MB) are not in the repository: the scripts write them
there, and `summarise.py` and the analysis scripts read them from there. `summary.tsv` and `step1-summary.tsv` hold
what was derived from them, so a path under `runs/` named in this document is where a rerun puts that file.

- `run-step1.sh`: S3 harsh twice, the spike as it is (outputs moved to `step1-runs/`, `step1-summary.tsv`).
- `run-step3.sh`: same build, A (switches off) against B (all three on), order A B B A in one session for S3 harsh
  and for S2 400/s (120 s, 20 s warmup), then one S3 run per single switch.
- `run-step3-s2-single.sh`: one S2 run per single switch, then one more A and B pair (S2Ac, S2Bc).
- `run-step4.sh`: S2 in the order A B K K B A, then S3 harsh in the order B K K B (labels S2Ad, S2Ae, S2Bd, S2Be,
  S2Ka, S2Kb, S3Bc, S3Bd, S3Ka, S3Kb).
- `run-step5.sh`: K against R (K and `tandem.spike.claimStayBackoff`), S3 harsh in the order K R R K, then S2 in
  the order K R R K (labels S3Kc, S3Ra, S3Rb, S3Kd, S2Kc, S2Ra, S2Rb, S2Kd).
- `run-step6.sh`: R against C (R and `tandem.spike.claimRun=16`), S3 harsh in the order R C C R, then S2 in the order
  R C C R, once per build of the run claim: `main` on the first build (S3Rc, S3Ca, S3Cb, S3Rd, S2Rc, S2Ca, S2Cb,
  S2Rd), `main2` on the second, whose head gate was asked backwards (S3Re, S3Ga, S3Gb, S3Rf, S2Re, S2Ga, S2Gb, S2Rf),
  `main3` on the third, as it stands (S3Rg, S3Va, S3Vb, S3Rh, S2Rg, S2Va, S2Vb, S2Rh), then `high`, S3 at 800/s with
  C twice (S3Ha, S3Hb). R is the same code in all three.
- `run-step7.sh`: S2 in the order R C C R on the evening's build (S2Ri, S2Ta, S2Tb, S2Rj).
- `run-diag6.sh`: one S3 harsh run of C on the second build with `auto_explain` (S3Xa, its PostgreSQL log in
  `runs/S3Xa_pg.log`), not in the tables.
- `run-diag8.sh`: step 8, one run with `diag8-sampler.sh` (every `pg_stat_statements` entry, table and index
  statistics, per process CPU from `/proc`, wait events every 50 ms) and autovacuum and checkpoint logging (labels
  S3Pa to S3Pf, S3Pm, S2Pa); `analyse8.py` turns one run into the per statement, CPU, wait, table and per slice
  tables, `writer-phases.py` into the writer's phases. S2Pn is a plain `run-one.sh` run, the reference for what the
  samplers cost.
- `run-step9.sh`: step 9, arm C with the benchmark harness's generator switched to `UPDATE ... RETURNING`
  (`-Dbench.generator.updateReturning=true`): `A` S3 harsh old new new old (S3Oa, S3Na, S3Nb, S3Ob), `B` one
  `run-diag8.sh` run (S3Qa), `D` S2 old then new (S2Oa, S2Na); before each run it stops `knowledgeconstructiond` if
  it uses more than 20 percent of a core. `writer-phases9.py` follows a write of either generator (optionally over a
  span of the window, `label@from-to`), `slices9.py` cuts a `run-diag8.sh` run into spans.
- `run-step10.sh`: step 10, a snapshot held open from another session for 45 or 20 s of a 120 s window, arm C and
  main (`~/Workspaces/tandem-baseline`, through `run-diag8.sh`'s `TANDEM_TREE`), every run a `run-diag8.sh` run with
  the generator on `UPDATE ... RETURNING`: `A` C S3 300/s control, 45 s, 20 s (S3Ya, S3Yb, S3Yc), `P` main's rate
  probes (S3Mp 100/s, S3Mq 50/s), `M 50` main control and held, then C held (S3Ma, S3Mb, S3Yd), `S` C S2 400/s held then
  control (S2Ya, S2Yb), `T` S2 held 20 s (S2Yc), `E` C S3 300/s held with `explain10.sh` (S3Ye, plans in
  `runs/S3Ye-explain/`). `hold10.sh` holds the snapshot and reads the queue every second (`<label>_queue.tsv`,
  `<label>_hold.log`); `analyse10.py` cuts a run into the spans before, during and after the hold, every 5 s, and lists
  the autovacuum passes (`runs/<label>_analyse10.txt`).
- `run-step11.sh`: step 11, which of arm C's switches pay, every run a `run-one.sh` run with the generator on
  `UPDATE ... RETURNING`: `A` S3 harsh in the order O R C C R O (S3La, S3Ua, S3Ja, S3Jb, S3Ub, S3Lb), `S` S2 400/s in
  the same order (S2La, S2Ua, S2Ja, S2Jb, S2Ub, S2Lb), `P <label> <letters> [S2]` one run of R plus the switches the
  letters name (the labels of the step are listed in the script's header). It stops `knowledgeconstructiond` above
  20 percent of a core and waits for `XprotectService` to fall below 20 percent before each run.
- `run-step12.sh`: step 12, the unified cycle, every run a `run-one.sh` run with the generator on `UPDATE ...
  RETURNING`: `S` S2 400/s in the order 1 16 K K 16 1 (S2e1a, S2e16a, S2eKa, S2eKb, S2e16b, S2e1b), `A` S3 harsh in the
  same order (S3e1a, S3e16a, S3eKa, S3eKb, S3e16b, S3e1b). Arm K runs commit 23274b8 from a tree exported with `git
  archive` (`K_TREE`, through `run-one.sh`'s `TANDEM_TREE`); `summarise.py` adds `tree:<folder>` to such a run's
  props.
- `run-step13.sh`: step 13, the adaptive claim on and off at a run of 1 and of 16 (arms A1, I1, A16, I16), every run
  with the generator on `UPDATE ... RETURNING`: `S` S2 400/s, `A` S3 harsh, `R` S1 with 2 workers, `O` S11 with the
  relay stopped 300 s, `P` S3 at 200/s with the Kafka broker paused 20 s (`pause13.sh`, and `hold10.sh` reading the
  queue), `H` a snapshot held 45 s (`run-diag13.sh`, which is `run-diag8.sh` with the properties given as they are),
  `X <label> <arm> <phase>` one more run; the labels are listed in the script's header and in step 13. Before each run
  it stops `knowledgeconstructiond` above 20 percent of a core and waits up to 60 s for `XprotectService` and
  `mediaanalysisd` (for `spotlightknowledged` once per invocation). `analyse13.py` prints every run's figures for every
  scenario of the step (`runs/step13_analyse13.txt`); `summarise.py` marks a held or paused run in its props.
- `run-step14.sh`: step 14, the variant tree (every claim on `CLAIM_RUN_SQL`, the diff is in step 14; `V_TREE`, through
  `run-one.sh`'s and `run-diag13.sh`'s `TANDEM_TREE`) against this tree's defaults, every run with the generator on
  `UPDATE ... RETURNING`: `S` S2 400/s, `A` S3 harsh, `P` S3 at 200/s with the broker paused 20 s, `H` S2 with a
  snapshot held 45 s (`run-diag13.sh`), `O` S11, `R` S1 with 2 workers, `X <label> <arm> <phase>` one more run; arms V1,
  A1 and V16, labels in the script's header. `analyse13.py` prints the S2, S3, S11 and S1 figures
  (`runs/step14_analyse13.txt`), `analyse10.py` the held runs'.
- `step8-explain/`: the generator's transaction run by pgbench in a PostgreSQL 17 container (`pgbench-writer.sh`,
  `writer.sql`, `writer-noinsert.sql`, `writer-lean.sql`, `writer-returning.sql`), no relay, no JVM.
- `step6-explain/`: EXPLAIN (ANALYZE, BUFFERS) of the four claims on PostgreSQL 17 (`run.sh`, the SQL taken from
  `JdbcOutboxStore` by `extract.py`), one worker's 32 buckets of 256, capacity 100, run length 16, on 200000 DONE
  rows plus: a hot chain of 15000 PENDING rows (`hot.sql`), the same with 9000 hot rows marked DONE since the last
  vacuum (`deadhot.sql`), with a snapshot held open across that (`deadhot-held.sql`), with statistics from before the
  hot aggregate existed (`stale-small.sql`), and two normal queues (`normal.sql`: 400 rows over 300 aggregates, 100
  heads in flight; `normal2.sql`: 400 rows over 150 aggregates, chains of 2 or 3). `plan-<dataset>-<claim>.txt` keeps
  each plan; the `-forward-gate` plans are the first build's run claim.
- `poll-ramp-sim.py`: the simulation of one worker's loop; `python3 poll-ramp-sim.py` prints p50 / p95 / p99 for
  three seeds, claims and relay transactions per event for A, each switch alone, B and K.
- `summarise.py` builds `summary.tsv` / `step1-summary.tsv`: per run the headline numbers, the writer, claims and
  commits per event (`pg_stat_statements` calls and the timeline's `xact_commit` against events received, over the
  drain until the last hot row for S3, over the measured window for S2), the share of those claims run id-ordered and
  their mean cost, the cycle phases over the drain and the share of the drain spent in cycles over 50 ms. The
  drain starts at the first full second without writes.

"Lost" in the harness's summary counts the rows still queued at the drain timeout; `lost_minus_queued` is 0 or -1 in
every run, so nothing was lost.
