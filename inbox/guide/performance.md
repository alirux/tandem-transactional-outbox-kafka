# Performance

What the inbox costs per event, what a duplicate costs, how the marks grow against a table of processed
messages, and how long an event takes from the producer's commit to the consumer's.

!!! question "The question this page answers"
    **How much does the high-water mark cost me in throughput and latency, and how does its state grow?**

!!! warning "The figures are not here yet"
    This page is the structure of the results. The figures arrive with the first run on the reference
    host, archived in `docs/benchmark-results/` of the repository; each one will link to its archive.
    Until then, read the scenarios below as what will be measured, not as a claim.

The harness is `tools/tandem-inbox-benchmark` (not published): real PostgreSQL and Kafka containers, the
production configuration of every client, the warm up excluded, latencies recorded in a histogram without
coordinated omission. The scenarios and their rules are in the design
([HLD-benchmark](https://github.com/alirux/tandem-inbox/blob/main/docs/HLD-benchmark.md)).

## 1. The host

The host the figures were measured on: its CPU, memory and disk, the versions of PostgreSQL, Kafka and
the JDK, the size of the events, the number of partitions, the number of connections, and the date and
commit of the run. Read every figure as belonging to that host, and as a floor on a larger one.

| What | Value |
|---|---|
| Host | To be filled with the first archived run |
| PostgreSQL, Kafka, JDK | To be filled |
| Events, partitions, connections | To be filled |
| Run (date, commit) | To be filled |

## 2. The overhead

The same handler, with no deduplication and with the inbox, on the same load: what the conditional write
on the mark adds to throughput and to the latency of one event (`tandem.inbox.handle.latency`, p50 and
p99). Measured for the plain tier, and for the Spring Kafka annotation tier against it, to show the cost
of the proxy and of the per record lookup.

| Scenario | Throughput | p50 | p99 |
|---|---|---|---|
| No deduplication (baseline) | To be filled | To be filled | To be filled |
| Inbox, plain tier | To be filled | To be filled | To be filled |
| Inbox, Spring Kafka annotation tier | To be filled | To be filled | To be filled |

## 3. Duplicates

What a discarded event costs, at 0%, 10% and 100% duplicates (a full re read of the topic), and that a
re read raises no `tandem.inbox.order_violation.count`. Run with the two forms of the conditional write,
the plain one and the guarded one, to choose between them: the form chosen, and why, goes here.

| Duplicates | Throughput | p50 | p99 | Form |
|---|---|---|---|---|
| 0% | To be filled | To be filled | To be filled | To be filled |
| 10% | To be filled | To be filled | To be filled | To be filled |
| 100% | To be filled | To be filled | To be filled | To be filled |

## 4. The growth of the marks

The price of the design is one row per aggregate ever seen, never removed ([the idea](index.md)). Two
measurements show what that costs:

- **By aggregate count**, from ten thousand to ten million: the size of the mark table and of its index,
  and their effect on the latency of the write.
- **Against a table of processed messages**, the classic inbox, on the same load: the size of each over
  time, the cost of cleaning the processed table, and, for short lived aggregates (an order with four
  events) over weeks of traffic, when the marks overtake a processed table that keeps seven days.

| Aggregates | Mark table | Index | p99 of the write |
|---|---|---|---|
| 10 thousand | To be filled | To be filled | To be filled |
| 1 million | To be filled | To be filled | To be filled |
| 10 million | To be filled | To be filled | To be filled |

The conclusion this section will state is the rule of thumb of [the introduction](index.md): the marks
suit aggregates that receive many events, and with many short lived aggregates they can outgrow a table
of processed messages that has a retention window.

## 5. End to end latency

With Tandem on the producer side: the time from the producer's commit to the consumer's commit, p50 and
p99, at a steady load, and the throughput of the whole chain. Alongside it, the result of the failure
scenarios (a relay failover, a consumer crash, a broker restart), counted at the end: every effect
applied exactly once.

| Scenario | p50 | p99 | Effects applied exactly once |
|---|---|---|---|
| Steady load | To be filled | To be filled | To be filled |
| Consumer crash and rebalance under load | not applicable | not applicable | To be filled |

## 6. How to read a figure

- Compare scenarios within one run, never across hosts.
- The overhead depends on your handler: a handler that takes ten times longer than the mark makes the
  mark's cost small, and a trivial one makes it the bulk. Measure with your own handler with
  [the harness](https://github.com/alirux/tandem-inbox/tree/main/tools/tandem-inbox-benchmark) when it matters.
- Consumer lag and `tandem.inbox.stuck.age_seconds` ([Observability](observability.md#1-the-metrics))
  tell you in production whether the consumer keeps up.
