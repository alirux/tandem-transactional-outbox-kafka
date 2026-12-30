# Performance

What the inbox costs per event, what a duplicate costs, how the marks grow against a table of processed
messages, and how long an event takes from the producer's write to the consumer's commit.

!!! question "The question this page answers"
    **How much does the high-water mark cost me in throughput and latency, and how does its state grow?**

The harness is `tools/tandem-inbox-benchmark` (not published): real PostgreSQL and Kafka containers, the
warm up excluded, latencies recorded in a histogram without coordinated omission, every effect counted
at the end. Every figure on this page comes from the archive of
[the first release's runs](https://github.com/alirux/tandem-transactional-outbox-kafka/tree/main/inbox/docs/benchmark-results/2026-11-21-first-release),
which holds the logs, the raw CSV and the command. All of them are from PostgreSQL: MySQL has not been measured
([On MySQL](mysql.md#6-cost)).

## 1. The host

!!! warning "A laptop, not a reference host"
    These runs were made on the maintainer's laptop. Throughput in events per second is a property of
    that machine. What travels to your hardware is the overhead **against the baseline of the same
    run**, and the sizes.

| What | Value |
|---|---|
| Host | Intel Core i7-8850H (6 cores), 16 GB, macOS; Docker Desktop VM with 12 CPUs and 8 GB |
| PostgreSQL, Kafka, JDK | `postgres:16-alpine` untuned and durable (`fsync`, `synchronous_commit`, `full_page_writes` on, checked at the start of every run), `apache/kafka:3.9.1` single broker, OpenJDK 25 |
| Events, partitions, connections | 128 byte JSON, 16 partitions, 16 connections, 4 consumer threads |
| Runs | 2026-11-21, Tandem Inbox before its first release, Tandem `1.0.0-rc.3`; three runs in one session, the variants of each comparison drained in alternate order (A B, B A, A B), the host's state recorded at the start and end of each |

## 2. The overhead

The handler of every scenario does two statements: it adds an amount to a balance and writes a row to a
ledger. The baseline runs it in a transaction with no deduplication; the inbox adds the conditional write
on the mark to the same transaction. A topic of 60 thousand records is drained as fast as the consumer
can; the time is that of one record, from the start of its transaction to its commit.

| Scenario | Throughput | p50 | p99 |
|---|---|---|---|
| No deduplication (baseline) | 1499 to 1662 /s | 2.25 to 2.41 ms | 3.31 to 4.45 ms |
| Inbox, plain tier | 1254 to 1263 /s | 2.95 to 2.98 ms | 4.19 to 4.41 ms |
| Inbox with Micrometer, MDC and OpenTelemetry | 1206 to 1249 /s | 2.99 to 3.05 ms | 4.07 to 5.21 ms |
| Spring Kafka, plain tier (`@Transactional`) | 1244 to 1280 /s | 2.94 to 3.07 ms | 4.27 to 4.46 ms |
| Spring Kafka, annotation tier (`@TransactionalInbox`) | 1242 to 1281 /s | 2.96 to 3.13 ms | 4.20 to 4.84 ms |

Ranges are three runs.

![Throughput and service time of the baseline, the inline inbox and the inline inbox with observability, bars with the range over three runs](assets/benchmark/overhead.svg)

- **The inbox costs one round trip to PostgreSQL per event**: 0.57 to 0.70 ms at p50 here, 16% to 24% of
  the throughput of a handler that does two statements and a durable commit, and nothing else. The heavier
  your handler, the smaller that share: a handler that takes 10 ms pays about 6%. The inbox adds no commit:
  its write rides in the transaction the handler already has.
- **The adapters cost little**: 0 to 4 points of throughput on top.
- **The annotation costs what the explicit call costs**: the two Spring tiers are within 2.5% of each
  other, in either direction.
- **The order of the drains matters as much as the inbox's own spread**: the baseline ran at 1662 per
  second when drained first and at 1499 when drained last, while the inbox stayed at 1254 to 1263. That is
  why the drains alternate and the figures are ranges.

## 3. Duplicates

A duplicate runs the conditional write and a read of the mark, and skips the handler. Drains with 0%,
10% and 100% duplicates, then, for 100%, a second consumer group reading the whole topic again.

| Duplicates | Throughput, plain form | Throughput, guarded form |
|---|---|---|
| 0% | 1279 to 1320 /s | 1235 to 1242 /s |
| 10% | 1297 to 1337 /s | 1290 to 1309 /s |
| 100%, a full re read | 1568 to 1603 /s | 2096 to 2203 /s |

- **A duplicate is cheaper than a new event**: a full re read runs about 20% faster than a read of new
  events with the plain form, and raises no `tandem.inbox.order_violation.count` (0 in every run).
- **The form**: the guarded form of the conditional write reads the mark before writing it. On a
  duplicate the plain form still locks the row of the mark, which writes to the WAL, so its commit waits
  for the disk; the guarded form writes nothing, and its commit does not wait. On a full re read it is
  about 35% faster. On new events it is 1% to 6% slower, within the spread of the runs, and it costs
  PostgreSQL 10% to 15% more CPU (§6) for its extra read. New events are the normal case, so Tandem Inbox
  keeps the **plain form**.


![Throughput by share of duplicates, plain and guarded form, bars with the range over three runs](assets/benchmark/duplicates.svg)

## 4. The growth of the marks

The price of the design is one row per aggregate ever seen, never removed ([the idea](index.md)).

**By aggregate count.** The mark table pre-filled, then a drain over it:

| Marks | Table | Index | Throughput | p99 of the write |
|---|---|---|---|---|
| 10 thousand | 1.2 MiB | 0.8 MiB | 1285 /s | 4.00 ms |
| 100 thousand | 15 MiB | 10 MiB | 1273 /s | 4.29 ms |
| 1 million | 134 MiB | 99 MiB | 1243 /s | 4.36 ms |
| 10 million | 1.26 GiB | 0.97 GiB | 1337 /s | 4.01 ms |

A mark takes about 240 bytes with its index. Ten million aggregates do not slow the write: throughput and
p99 stay within the spread of one run.

![Size of the mark table and its index, and p50 and p99 service time, by number of marks on a logarithmic axis](assets/benchmark/marks.svg)

**Against a table of processed messages**, the classic inbox (one row per event, `ON CONFLICT DO
NOTHING`, cleaned after 7 days): on the same records the processed table is 5% to 16% faster in every run
(1372 to 1411 against 1179 to 1308 per second) and costs 10% to 17% less CPU per event. The cause is not
isolated: here two events in three update a mark that exists, while the processed table only inserts.
Deleting
60 thousand expired rows takes under a tenth of a second.
Their sizes differ in how they grow. With short lived aggregates, orders of four events, 20 thousand new
orders a day:

| Week | Marks | Processed table (7 days kept) |
|---|---|---|
| 1 | 33 MiB | 61 MiB |
| 2 | 67 MiB | 132 MiB |
| 4 | 136 MiB | 179 MiB |
| 6 | 205 MiB | 182 MiB |
| 8 | 274 MiB | 182 MiB |

The processed table stops growing once its retention is full; the marks grow by one row per order, for
ever. **Here the marks overtake it in the sixth week.** With aggregates that receive many events over a
long life (a customer, an account), the marks stay far smaller: one row however many events. That is the
rule of thumb of [the introduction](index.md).

![Size of the mark table against a processed table with 7 days retention per simulated week, with the crossover marked](assets/benchmark/growth.svg)

## 5. End to end latency

With Tandem on the producer side (`lockedWrite()`, its relay polling every 50 ms) and the inbox on the
consumer (four consumers in one group), all in one process so that one clock measures both ends. Both
databases live in one PostgreSQL, as in the examples, so the producer and the consumer share its WAL:

| Scenario | Result |
|---|---|
| Steady load, 500 events per second | From the intended time of the producer's write to the consumer's commit: p50 31 to 32 ms, p99 79 to 186 ms, p99.9 109 to 275 ms over three runs. From the relay's publish to the consumer's commit, the consumer's share with Kafka: p50 15 to 18 ms, p99 63 to 151 ms. |
| A relay failover, a consumer crash after its commit, a broker paused 10 s | 35 thousand events, 35 thousand effects, 1 duplicate discarded. |
| Two consumers in one group, crashed nine times under load | 30 thousand events, 30 thousand effects, 288 duplicates discarded: what a crashed consumer had applied and not yet committed to Kafka, read again by the one that took its partitions. |
| 20 reorders injected on purpose (a producer without `lockedWrite()`) | `tandem.inbox.order_violation.count` = 20: every reorder seen, none hidden. |
| Tracing on | One trace per event, from the producer's write to the consumer's span: [the example trace](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/inbox/docs/benchmark-results/2026-11-21-first-release/run8-e/a/trace-example.json). |

![Latency of the steady load at 500 events per second, end to end and from the relay's publish, p50, p99 and p99.9 on a log scale](assets/benchmark/latency.svg)

- **Of the 31 ms, the consumer takes about 16**: Kafka's delivery, the wait behind the records polled
  before it, and its transaction. The rest is the producer's: its transaction, the relay's poll and claim,
  and the publish.
- **The tail is the WAL's.** A probe run (`--probe`, archived) puts every slow second next to what
  PostgreSQL did: more than half of the samples of the active backends, producer and consumer alike, are a
  wait on the flush of the WAL (`WALWrite`, `WALSync`), which both databases share in this one instance. A
  consumer transaction then takes about 10 ms at p99, against about 4 ms in a drain, and the records polled after it wait in
  the batch. With the producer's and the consumer's databases on separate servers, as is usual, each pays
  only its own flushes.
- **Size the consumers for durable commits.** With two consumers, the first durable runs of this scenario
  queued: a transaction of about 4 ms makes two consumers apply about 500 events a second, the offered
  rate, and the p50 went from 56 ms to 3.1 s between runs. Four consumers hold the rate. Watch consumer lag
  and `tandem.inbox.stuck.age_seconds` ([Observability](observability.md#1-the-metrics)) for the same
  sign in production.
- **PostgreSQL's time goes to the producer**: 3.2 to 3.7 s of PostgreSQL CPU per thousand events end to
  end, against about 0.8 s for the consumer alone (§6). Most of the difference is the relay's claim and the
  updates of its outbox rows.

**An earlier tail, found and fixed.** The first runs of `E1`, still with `fsync=off`, had a p99 anywhere
from 90 ms to 7.7 s. A probe of the
harness (`--probe`) that records every second the latency of each stage next to what PostgreSQL was doing
showed the cause: the harness empties Tandem's outbox before the scenario, which also empties its
statistics, and until autovacuum analyzes the table again PostgreSQL claims pending rows with a bitmap scan.
That plan never marks the index entries of delivered rows as dead, so every claim walks all of them and the
relay falls further behind each second; autovacuum's first pass, at a moment set by its one minute cycle,
switched the plan and ended it. An outbox in production has its statistics, so `E1` now analyzes the
outbox early in its warm up, as Tandem's own benchmarks do.

![The p99 of each second of E1, with the outbox left to autovacuum and with the outbox analyzed in the warm up, on a log scale](assets/benchmark/tail.svg)

## 6. CPU per event

Throughput says how fast; CPU says what it costs. The drains of §2 to §4 also read the CPU time of the
harness JVM (the consumer, since the topic was filled before the window) and of the PostgreSQL and Kafka
containers (from the Docker API), over the measured window of each variant. Figures are milliseconds of
CPU per thousand events, from the first of the three runs
([run7-durable/a](https://github.com/alirux/tandem-transactional-outbox-kafka/tree/main/inbox/docs/benchmark-results/2026-11-21-first-release/run7-durable/a));
the total of the other two is within 11% of it for every variant.

| Variant | Consumer | PostgreSQL | Kafka | Total |
|---|---|---|---|---|
| No deduplication (baseline) | 199 | 592 | 36 | 827 |
| Inbox, plain tier | 257 | 843 | 32 | 1131 |
| Inbox with Micrometer, MDC and OpenTelemetry | 275 | 875 | 35 | 1184 |
| 0% duplicates, plain form | 235 | 814 | 20 | 1070 |
| 0% duplicates, guarded form | 240 | 957 | 26 | 1223 |
| 100% duplicates, a full re read, plain form | 200 | 703 | 23 | 926 |
| 100% duplicates, a full re read, guarded form | 193 | 538 | 33 | 764 |
| Marks (10% duplicates) | 237 | 838 | 40 | 1115 |
| Processed table (10% duplicates) | 211 | 779 | 17 | 1007 |

![CPU per 1000 events split into the consumer, PostgreSQL and Kafka for the baseline, the inline inbox, duplicates, and marks against a processed table](assets/benchmark/cpu-per-1k.svg)

- **The inbox adds about 0.3 ms of CPU per event**: 1131 against 827 ms per thousand, 37% more. Of that
  extra, 251 ms is PostgreSQL (the conditional write on the mark, one more statement per event) and 58 ms
  the consumer.
- **PostgreSQL dominates**: about 75% of the CPU of every variant, the consumer about 20%, Kafka 4% or
  less. The adapters add 53 ms per thousand on top of the plain inbox (5%).
- **A duplicate is cheaper than a new event** in CPU as it is in time: a full re read costs 926 against
  1070 ms per thousand with the plain form, 764 with the guarded form, which on new events costs 14% more.
- **A processed table costs a little less CPU than marks** here (1007 against 1115; 970 to 1023 against
  1115 to 1232 over the three runs): the saving of the marks is in the size of the state
  ([§4](#4-the-growth-of-the-marks)), not in the work per event.
- **Read differences under about 6% as noise**: the plain inbox with no duplicates appears twice in each
  run, as `I1` and as the 0% row of `I3`, and costs 1131 to 1142 and 1070 to 1138.
- **No variant saturates the host**: PostgreSQL uses about 1.1 cores and the consumer about 0.3 in every
  drain, in a VM with 12. The throughput of §2 is bound by the round trips and the durable commit of one
  transaction per record, not by CPU, so the CPU per event is the figure that travels better than the
  throughput.

![Cores used by the consumer, PostgreSQL and Kafka every second over the whole run, with the scenarios shaded](assets/benchmark/cpu-timeline.svg)

The time series of the whole run shows the same shape: a flat line per component through every drain, a
dip while a topic is filled and a table is sized between variants. Its `E1` segment, at the end, is not
quoted: that run had two consumers, too few for durable commits (§5).

## 7. How to read a figure

- Compare scenarios within one session, never across hosts. A difference within the range of the three
  runs is noise, not a finding.
- The database is durable here, as in production. A benchmark of your own on Testcontainers gets
  `fsync=off` unless it sets it: its commits never wait for the disk, and the share of the inbox looks
  larger than it is.
- The overhead depends on your handler: what the inbox adds is one statement in a transaction you
  already have. Measure with your own handler with
  [the harness](https://github.com/alirux/tandem-transactional-outbox-kafka/tree/main/inbox/tools/tandem-inbox-benchmark) when it matters.
- Consumer lag and `tandem.inbox.stuck.age_seconds` ([Observability](observability.md#1-the-metrics))
  tell you in production whether the consumer keeps up.
