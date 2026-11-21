# 2026-11-21: first release

The runs behind [Performance](../../../guide/performance.md) for `1.0.0-rc.1`. Commit `72dc101`, harness
`tools/tandem-inbox-benchmark` ([LLD-benchmark](../../LLD-benchmark.md)).

## Host

**Not a reference host** ([HLD-benchmark §5](../../HLD-benchmark.md#5-open-questions)): the maintainer's
laptop, so throughput is a property of this machine, not of the library. What travels is the overhead
against the baseline of the same run, and the sizes.

| What | Value |
|---|---|
| Machine | MacBook Pro, Intel Core i7-8850H (6 cores, 12 threads), 16 GB, macOS 15.8.3 |
| Docker | Docker Desktop, server 29.5.3, VM with 12 CPUs and 8 GB |
| PostgreSQL | `postgres:16-alpine`, default configuration except `fsync=off`, which Testcontainers sets on every container it starts (so a commit never waits for the disk); `synchronous_commit` on |
| Kafka | `apache/kafka:3.9.1`, one broker, KRaft, 16 partitions per topic |
| Harness JVM | OpenJDK 25.0.2, Kafka client 4.2.x (the line Spring Boot 4 manages) |
| Load | 128 byte JSON payloads, 60 thousand records per drain (20 s warm up excluded), 4 drain threads, 16 connections; paced runs at 500 events per second for 60 s |
| Producer (E*) | Tandem 1.0.0-rc.3, `lockedWrite()`, relay poll interval 50 ms, 2 workers |

## Runs

| Directory | Command | What it backs |
|---|---|---|
| `run1/` | `./gradlew :tandem-inbox-benchmark:loadTest --args="--out=<dir>"` | Every scenario, I1 to I7 and E1 to E4. `trace-example.json` is the trace of one event, E4. |
| `run2/`, `run3/` | the same with `I1,I3,I5` | The spread of the overhead, duplicate and processed table rows. |
| `run4-cpu/` | `./gradlew :tandem-inbox-benchmark:loadTest --args="--out=<dir> I1,I2,I3,I4,I5,E1"` (same host, same configuration, after the harness gained its CPU rows and `timeseries.csv`) | The CPU of the performance chapter: `cpu.*` rows per variant (harness JVM, PostgreSQL, Kafka) and `timeseries.csv`, one line per second for the whole run. Its throughput is close to run1 to run3. **Its `E1` rows are not representative**: the load driver of `E1` then wrote the four events of an order back to back, so they waited for each other on the lock of `lockedWrite()`; at 500 events per second it was at its own limit and fell behind (p50 4.9 s). Fixed before `run5-e1/`. The latency of the guide is run6's. |
| `run5-e1/a`, `b`, `c` | the same with `E1`, three times, after the fix of the load driver (the events of an order spread over 256 orders in flight) and with the second latency, from the relay's publish | Superseded by run6: the outbox had no statistics until autovacuum analyzed it (see below), so the p99 depended on when that happened (228 ms to 7.7 s). |
| `run6-e1/a`, `b`, `c` | the same with `E1`, three times, after `E1` analyzes the outbox early in its warm up | The end to end latency of the guide. |
| `run6-e1/probe` | the same with `--probe` | A run with the diagnosis: `e1-probe.csv` (one line per second: the latency of each stage, the outbox, autovacuum, checkpoints, WAL, GC, the wait events of PostgreSQL) and `postgres.log`. |
| `run6-e1/diagnosis-before` | `E1 --probe` before the fix; `e1-plans.txt` is the plan of the claim every 10 s, from a temporary addition to the probe; `e1-probe-with-analyze.csv` is a run with only an `ANALYZE` added three seconds in | How the tail was attributed (below). |

**The tail of `E1`.** Before run6, the p99 of `E1` went from 88 ms to 7.7 s between runs on the same
code. The probe put each slow second next to the rest: in every slow run the slow seconds came before the
first autovacuum of `tandem_outbox`, and stopped with it. The harness truncates the outbox before the
scenario, which leaves it without statistics, and until the first `ANALYZE` the claim of Tandem's relay
is a bitmap scan of `idx_tandem_outbox_pending_id` (`e1-plans.txt`). A bitmap scan never marks the entries
of delivered rows as dead, so each claim walked every row delivered since the reset (22 thousand dead
tuples by the first autovacuum), the relay published in bursts, and the consumers queued behind them.
After the analyze the claim is an index scan, which marks them. When autovacuum's one minute cycle reached
the `orders` database set how long that lasted, hence the spread. With an `ANALYZE` three seconds in, the
plan is an index scan from the start (`e1-probe-with-analyze.csv`), as in production and as Tandem's own
benchmarks analyze each state they seed. Of twelve runs with the fix, eight held a p99 under 60 ms; in the
other four, for one to three seconds every stage slowed at once (both transactions and the offset commit
about four times), with no autovacuum, checkpoint, GC or wait event in PostgreSQL: the host, not a
component of the chain.

Each directory holds the log (`loadtest.log`, the configuration on its first line, one `PASS|FAIL` line per
scenario) and `results.csv` (`scenario,variant,metric,value,unit`). Every scenario passed in every run:
each effect applied exactly once. `run4-cpu/` also holds `timeseries.csv`
(`elapsed_s,scenario,variant,harness_cpu_cores,postgres_cpu_cores,kafka_cpu_cores,records_done`).

## Headlines

- **Overhead** (I1, three runs): the inbox costs 25.5% to 32.3% of the throughput of a handler that does
  two statements and nothing else, and 0.65 to 0.79 ms at p50 per event: one more round trip to
  PostgreSQL. The adapters (Micrometer, MDC, OpenTelemetry) add 0 to 2 points more.
- **Spring** (I2): the annotation tier costs the same as the plain tier (1545 against 1562 per second).
- **Duplicates** (I3): a duplicate is cheaper than a new event (a re read of the whole topic runs at 2051
  to 2115 per second, against 1508 to 1644 for new events). The guarded form of the conditional write
  gains at most 2% on a re read and loses 2.5% to 13% on new events: **the plain form stays**.
- **Growth** (I4): 10 million marks take 1.29 GB of table and 1.0 GB of index; the throughput of the
  write is unchanged from 10 thousand to 10 million marks, p99 rises from 3.4 to 4.1 ms.
- **Against a processed table** (I5, I6): the same throughput. With orders of 4 events, 20 thousand
  orders a day and a 7 day retention on the processed table, the marks overtake it in week 6.
- **End to end** (E1, run6): p50 25 to 26 ms at 500 events per second from the producer's write, 13 ms
  from the relay's publish; p99 46 to 137 ms end to end, p99.9 60 to 306 ms. PostgreSQL spends about 1.8 s
  of CPU per thousand events end to end, most of it on the claim of Tandem's relay, against 0.7 to 0.8 s
  for the consumer's drains. The earlier measurements (run1 with the old load driver, run5 with an outbox
  left without statistics) are superseded. Through a relay failover, a consumer crash and a 10 s broker
  pause (E2), 35 thousand events had 35 thousand effects, 11 duplicates discarded. The 20 reorders
  injected in E3 gave an `order_violation.count` of 20.
- **CPU** (run4): per thousand events the inbox costs 1078 ms of CPU against 803 ms for the baseline
  (+34%), almost all of the extra in PostgreSQL (228 of the 275 ms more); Kafka is under
  5% of the total in every drain. See [Performance](../../../guide/performance.md#6-cpu-per-event).

## Charts

The charts of the guide are drawn from these archives, never from numbers typed by hand:

```bash
python3 docs/benchmark-results/render-charts.py          # writes guide/assets/benchmark/*.svg
python3 docs/benchmark-results/render-charts.py --check  # fails when the SVGs differ from a fresh render
```

Python standard library only. Re run `--check` after changing an archive or the script; it is not wired
into Gradle.

## Reproduce

From the repository root, Docker running:

```bash
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/run"
```
