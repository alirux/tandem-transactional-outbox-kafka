# Tandem Inbox: Benchmarks

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#11-benchmarks).

Two harnesses: the inbox alone, and the whole chain with Tandem. Both follow the measurement rules of
Tandem's load testing plan (`../tandem/docs/HLD-load-testing.md`): the production configuration of
every client, warm up excluded, latencies recorded in HdrHistogram without coordinated omission, real
containers, a stated reference host.

## 1. Module

`tandem-inbox-benchmark`: not published, so it may use JDK 25 and heavy dependencies, as
`tandem-benchmark` does. A smoke run of every scenario in CI keeps it alive; the full runs are manual
and their results committed.

## 2. The inbox alone

A load driver writes CloudEvents records straight to Kafka, as Tandem would, and the consumer under
test applies them to PostgreSQL.

| Scenario | Measures |
|---|---|
| Baseline: the same handler with no deduplication | The reference for every other row. |
| Inline mode, separate mark | Overhead per event (throughput, `handle.latency` p50 and p99) against the baseline. |
| Spring Kafka tier: the annotation tier and the plain tier, on the same handler | The cost of the proxy and of the per record lookup of the annotation tier, against the inline mode above. |
| Duplicate ratio 0%, 10%, 100% (a full re read of the topic) | The cost of discarding, and that a re read raises no `order_violation.count`. Run with the plain and with the guarded form of the conditional write ([HLD-data-model §5](HLD-data-model.md#5-open-questions)), to choose between them (the plain form, chosen with the first release). |
| Aggregate count from 10 thousand to 10 million | Growth of the mark table and of its index, and its effect on latency. |
| A processed messages table, the classic inbox | The same load on the alternative: table growth, cleanup cost, latency over time. |
| Short lived aggregates (an order with 4 events), weeks of traffic | The mark table, one row per aggregate ever seen and never removed, against a processed messages table with a 7 day retention: their sizes over time, and when the marks overtake it. |
| Crash and rebalance under load | Correctness: every effect applied exactly once, counted at the end. |

The rows on the processed messages table and on short lived aggregates are the measured form of the
README's claim, "an inbox that stores no messages", and of the price it states.

## 3. End to end with Tandem

A producer writes with Tandem's outbox, Tandem's relay publishes, a consumer with Tandem Inbox applies.
Tandem is a released artifact from Maven Central, never its repository. The harness lives in this
repository, as the examples do, and uses their story (orders and billing,
[HLD-examples §3](HLD-examples.md#3-the-story)) under load.

| Scenario | Measures |
|---|---|
| Steady load | Latency from the producer's commit to the consumer's commit, p50 and p99; throughput of the chain. |
| Relay failover, consumer crash, broker restart | Exactly once effects across the whole chain, counted at the end. |
| Unserialized producer, injected on purpose | `order_violation.count` on the consumer matches the reorders injected. |
| Tracing on | One trace from the producer's request to the consumer's effect, as a published example. |

Later scenarios, with their increments: the embedded mark (one write instead of two, increment 11),
the parallel per aggregate mode against inline under a slow handler (increment 6).

## 4. Targets and results

- No target before the first baseline run: the targets are set from it, then held by later runs. The
  first run, on a laptop, is archived in `docs/benchmark-results/2026-11-21-first-release/`; the targets
  wait for a run on the reference host.
- Results in `docs/benchmark-results/`, summarized in the guide; a combined Tandem and Tandem Inbox
  page on Tandem's performance page once the site section exists
  ([HLD-documentation §3](HLD-documentation.md#3-site)).

## 5. Open questions

- The reference host: the same as Tandem's, so that the two sets of numbers compare.
