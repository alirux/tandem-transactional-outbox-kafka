# Performance

What the inbox costs per event, what a duplicate costs, how the marks grow against a table of processed
messages, and how long an event takes from the producer's commit to the consumer's.

!!! question "The question this page answers"
    **How much does the high-water mark cost me in throughput and latency, and how does its state grow?**

The harness is `tools/tandem-inbox-benchmark` (not published): real PostgreSQL and Kafka containers, the
warm up excluded, latencies recorded in a histogram without coordinated omission, every effect counted
at the end. Every figure on this page comes from the archive of
[the first release's runs](https://github.com/alirux/tandem-inbox/tree/main/docs/benchmark-results/2026-11-21-first-release),
which holds the logs, the raw CSV and the command.

## 1. The host

!!! warning "A laptop, not a reference host"
    These runs were made on the maintainer's laptop. Throughput in events per second is a property of
    that machine. What travels to your hardware is the overhead **against the baseline of the same
    run**, and the sizes.

| What | Value |
|---|---|
| Host | Intel Core i7-8850H (6 cores), 16 GB, macOS; Docker Desktop VM with 12 CPUs and 8 GB |
| PostgreSQL, Kafka, JDK | `postgres:16-alpine` untuned except `fsync=off` (the Testcontainers default), `apache/kafka:3.9.1` single broker, OpenJDK 25 |
| Events, partitions, connections | 128 byte JSON, 16 partitions, 16 connections, 4 consumer threads |
| Run | 2026-11-21, commit `72dc101`, Tandem Inbox `1.0.0-rc.1` candidate, Tandem `1.0.0-rc.3` |

## 2. The overhead

The handler of every scenario does two statements: it adds an amount to a balance and writes a row to a
ledger. The baseline runs it in a transaction with no deduplication; the inbox adds the conditional write
on the mark to the same transaction. A topic of 60 thousand records is drained as fast as the consumer
can; the time is that of one record, from the start of its transaction to its commit.

| Scenario | Throughput | p50 | p99 |
|---|---|---|---|
| No deduplication (baseline) | 1913 to 2333 /s | 1.60 to 1.92 ms | 2.27 to 3.44 ms |
| Inbox, plain tier | 1408 to 1580 /s | 2.39 to 2.70 ms | 3.29 to 3.78 ms |
| Inbox with Micrometer, MDC and OpenTelemetry | 1372 to 1558 /s | 2.42 to 2.79 ms | 3.32 to 4.27 ms |
| Spring Kafka, plain tier (`@Transactional`) | 1562 /s | 2.46 ms | 3.36 ms |
| Spring Kafka, annotation tier (`@TransactionalInbox`) | 1545 /s | 2.51 ms | 3.43 ms |

Ranges are three runs; the Spring rows are one.

![Throughput and service time of the baseline, the inline inbox and the inline inbox with observability, bars with the range over three runs](assets/benchmark/overhead.svg)

- **The inbox costs one round trip to PostgreSQL per event**: 0.65 to 0.79 ms at p50 here, 25% to 32% of
  the throughput of a handler that does two statements and nothing else. The heavier your handler, the
  smaller that share: a handler that takes 10 ms pays under 8%.
- **The adapters cost almost nothing**: 0 to 2 points of throughput on top.
- **The annotation costs what the explicit call costs**: 1% of throughput between the two Spring tiers.

## 3. Duplicates

A duplicate runs the conditional write and a read of the mark, and skips the handler. Drains with 0%,
10% and 100% duplicates, then, for 100%, a second consumer group reading the whole topic again.

| Duplicates | Throughput, plain form | Throughput, guarded form |
|---|---|---|
| 0% | 1508 to 1608 /s | 1314 to 1511 /s |
| 10% | 1406 to 1644 /s | 1306 to 1557 /s |
| 100%, a full re read | 2051 to 2090 /s | 2080 to 2115 /s |

- **A duplicate is cheaper than a new event**: a full re read runs about 30% faster than a read of new events,
  and raises no `tandem.inbox.order_violation.count` (0 in every run).
- **The form**: the guarded form of the conditional write reads the mark before writing it, so that a
  duplicate takes no lock. It gains at most 2% on a full re read and loses up to 13% on new events. Tandem
  Inbox keeps the **plain form**.


![Throughput by share of duplicates, plain and guarded form, bars with the range over three runs](assets/benchmark/duplicates.svg)

## 4. The growth of the marks

The price of the design is one row per aggregate ever seen, never removed ([the idea](index.md)).

**By aggregate count.** The mark table pre-filled, then a drain over it:

| Marks | Table | Index | Throughput | p99 of the write |
|---|---|---|---|---|
| 10 thousand | 1.2 MiB | 0.8 MiB | 1560 /s | 3.35 ms |
| 100 thousand | 15 MiB | 10 MiB | 1613 /s | 3.29 ms |
| 1 million | 134 MiB | 99 MiB | 1558 /s | 3.44 ms |
| 10 million | 1.26 GiB | 0.97 GiB | 1594 /s | 4.15 ms |

A mark takes about 240 bytes with its index. Ten million aggregates do not slow the write; its p99 grows
by under a millisecond.

![Size of the mark table and its index, and p50 and p99 service time, by number of marks on a logarithmic axis](assets/benchmark/marks.svg)

**Against a table of processed messages**, the classic inbox (one row per event, `ON CONFLICT DO
NOTHING`, cleaned after 7 days): on the same records the two run at about the same throughput (1267 to 1640
against 1648 to 1668 per second; the lowest run of the marks had a single slow stretch, p99 21 ms), and deleting 60 thousand expired rows takes under a tenth of a second.
Their sizes differ in how they grow. With short lived aggregates, orders of four events, 20 thousand new
orders a day:

| Week | Marks | Processed table (7 days kept) |
|---|---|---|
| 1 | 33 MiB | 61 MiB |
| 2 | 67 MiB | 132 MiB |
| 4 | 136 MiB | 179 MiB |
| 6 | 205 MiB | 182 MiB |
| 8 | 274 MiB | 169 MiB |

The processed table stops growing once its retention is full; the marks grow by one row per order, for
ever. **Here the marks overtake it in the sixth week.** With aggregates that receive many events over a
long life (a customer, an account), the marks stay far smaller: one row however many events. That is the
rule of thumb of [the introduction](index.md).

![Size of the mark table against a processed table with 7 days retention per simulated week, with the crossover marked](assets/benchmark/growth.svg)

## 5. End to end latency

With Tandem on the producer side (`lockedWrite()`, its relay polling every 50 ms) and the inbox on the
consumer, all in one process so that one clock measures both ends:

| Scenario | Result |
|---|---|
| Steady load, 500 events per second | From the intended time of the producer's write to the consumer's commit: p50 25 to 26 ms, p99 46 to 137 ms, p99.9 60 to 306 ms over three runs. From the relay's publish to the consumer's commit, the consumer's share with Kafka: p50 13 ms, p99 27 to 120 ms. |
| A relay failover, a consumer crash after its commit, a broker paused 10 s | 35 thousand events, 35 thousand effects, 11 duplicates discarded. |
| Two consumers in one group, crashed nine times under load | 30 thousand events, 30 thousand effects, 8 duplicates discarded. |
| 20 reorders injected on purpose (a producer without `lockedWrite()`) | `tandem.inbox.order_violation.count` = 20: every reorder seen, none hidden. |
| Tracing on | One trace per event, from the producer's write to the consumer's span: [the example trace](https://github.com/alirux/tandem-inbox/blob/main/docs/benchmark-results/2026-11-21-first-release/run1/trace-example.json). |

![Latency of the steady load at 500 events per second, end to end and from the relay's publish, p50, p99 and p99.9 on a log scale](assets/benchmark/latency.svg)

- **Of the 25 ms, the consumer takes 13**: Kafka's delivery, the wait behind the records polled before it,
  and its transaction, about 4 ms. The other 12 ms are the producer's: its transaction, the relay's poll
  and claim, and the publish.
- **The tail is the host's.** Most runs hold a p99 under 60 ms from start to end. In about one run in three,
  every stage slows at once for one to three seconds: the transactions of the producer and of the consumer
  take four times longer, and so does the commit of the offsets, with no autovacuum, checkpoint, garbage
  collection or lock wait in that second. Nothing the run measures is busier; the laptop is. Expect a
  steadier tail on a host of your own.
- **PostgreSQL's time goes to the producer**: about 1.8 s of PostgreSQL CPU per thousand events end to end,
  against 0.7 to 0.8 s for the consumer alone (§6). Most of the difference is the relay's claim.

**How the tail was found.** The first runs of `E1` had a p99 anywhere from 90 ms to 7.7 s. A probe of the
harness (`--probe`) that records every second the latency of each stage next to what PostgreSQL was doing
showed the cause: the harness empties Tandem's outbox before the scenario, which also empties its
statistics, and until autovacuum analyzes the table again PostgreSQL claims pending rows with a bitmap scan.
That plan never marks the index entries of delivered rows as dead, so every claim walks all of them and the
relay falls further behind each second; autovacuum's first pass, at a moment set by its one minute cycle,
switched the plan and ended it. An outbox in production has its statistics, so `E1` now analyzes the
outbox early in its warm up, as Tandem's own benchmarks do.

![The p99 of each second of E1, with the outbox left to autovacuum and with the outbox analyzed in the warm up, on a log scale](assets/benchmark/tail.svg)

## 6. CPU per event

Throughput says how fast; CPU says what it costs. The same drains, in a fourth run on the same host
([run4-cpu](https://github.com/alirux/tandem-inbox/tree/main/docs/benchmark-results/2026-11-21-first-release/run4-cpu)),
also read the CPU time of the harness JVM (the consumer, since the topic was filled before the window) and
of the PostgreSQL and Kafka containers (from the Docker API), over the measured window of each variant.
Figures are milliseconds of CPU per thousand events.

| Variant | Consumer | PostgreSQL | Kafka | Total |
|---|---|---|---|---|
| No deduplication (baseline) | 215 | 549 | 40 | 803 |
| Inbox, plain tier | 269 | 777 | 32 | 1078 |
| Inbox with Micrometer, MDC and OpenTelemetry | 298 | 810 | 36 | 1143 |
| 0% duplicates | 236 | 708 | 19 | 962 |
| 100% duplicates, a full re read | 189 | 546 | 18 | 753 |
| Marks (10% duplicates) | 241 | 704 | 40 | 985 |
| Processed table (10% duplicates) | 232 | 721 | 19 | 972 |


![CPU per 1000 events split into the consumer, PostgreSQL and Kafka for the baseline, the inline inbox, duplicates, and marks against a processed table](assets/benchmark/cpu-per-1k.svg)

- **The inbox adds about 0.28 ms of CPU per event**: 1078 against 803 ms per thousand, 34% more. Of that
  extra, 228 ms is PostgreSQL (the conditional write on the mark, one more statement per event) and 54 ms
  the consumer.
- **PostgreSQL dominates**: about 70% of the CPU of every variant, the consumer about 25%, Kafka 5% or
  less. The adapters add 65 ms per thousand on top of the plain inbox (6%).
- **A duplicate is cheaper than a new event** in CPU as it is in time: a full re read costs 753 against
  962 ms per thousand.
- **Marks and a processed table cost the same CPU** (985 against 972): the saving of the marks is in the
  size of the state ([§4](#4-the-growth-of-the-marks)), not in the work per event.
- **Read differences under about 12% as noise**: the plain inbox with no duplicates appears twice in the
  run, as `I1` and as the 0% row of `I3`, and costs 1078 and 962.
- **No variant saturates the host**: PostgreSQL uses about 1.1 cores and the consumer about 0.4 in every
  drain, in a VM with 12. The throughput of §2 is bound by the round trips of one transaction per record,
  not by CPU, so the CPU per event is the figure that travels better than the throughput.

![Cores used by the consumer, PostgreSQL and Kafka every second over the whole run, with the scenarios shaded](assets/benchmark/cpu-timeline.svg)

The time series of the whole run shows the same shape: a flat line per component through every drain, a
dip while a topic is filled and a table is sized between variants. Its `E1` segment, at the end, is not
quoted: that run used a first load driver of `E1` that fell behind, since replaced (see
[the archive](https://github.com/alirux/tandem-inbox/tree/main/docs/benchmark-results/2026-11-21-first-release)).

## 7. How to read a figure


- Compare scenarios within one run, never across hosts.
- The overhead depends on your handler: what the inbox adds is one statement in a transaction you
  already have. Measure with your own handler with
  [the harness](https://github.com/alirux/tandem-inbox/tree/main/tools/tandem-inbox-benchmark) when it matters.
- Consumer lag and `tandem.inbox.stuck.age_seconds` ([Observability](observability.md#1-the-metrics))
  tell you in production whether the consumer keeps up.
