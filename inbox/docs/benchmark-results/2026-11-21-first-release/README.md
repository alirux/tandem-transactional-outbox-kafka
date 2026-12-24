# 2026-11-21: first release

The runs behind [Performance](../../../guide/performance.md) for the first release, harness
`tools/tandem-inbox-benchmark` ([LLD-benchmark](../../LLD-benchmark.md)). **The guide quotes `run7-durable`
and `run8-e` only.** `run1` to `run6` ran PostgreSQL with `fsync=off`, which Testcontainers sets on every
container it starts: their commits never waited for the disk. They are withdrawn, and kept for the record
and for the diagnoses they hold.

## Host

**Not a reference host** ([HLD-benchmark §5](../../HLD-benchmark.md#5-open-questions)): the maintainer's
laptop, so throughput is a property of this machine, not of the library. What travels is the overhead
against the baseline of the same run, and the sizes.

| What | Value |
|---|---|
| Machine | MacBook Pro, Intel Core i7-8850H (6 cores, 12 threads), 16 GB, macOS 15.8.3 |
| Docker | Docker Desktop, server 29.5.3, VM with 12 CPUs and 8 GB |
| PostgreSQL | `postgres:16-alpine`, default configuration, durable: `fsync`, `synchronous_commit` and `full_page_writes` on the command line and read back from `pg_settings` at the start of every run (the third line of each `loadtest.log`). `run1` to `run6`: `fsync=off`, the Testcontainers default |
| Host state | Spotlight indexing off, swap 0.5 to 0.8 GB of 2 GB, on mains power; `host-state.txt` in each run of `run7-durable` and `run8-e`, at its start and end |
| Kafka | `apache/kafka:3.9.1`, one broker, KRaft, 16 partitions per topic |
| Harness JVM | OpenJDK 25.0.2, Kafka client 4.2.x (the line Spring Boot 4 manages) |
| Load | 128 byte JSON payloads, 60 thousand records per drain (20 s warm up excluded), 4 drain threads, 16 connections; paced runs at 500 events per second for 60 s |
| Producer (E*) | Tandem 1.0.0-rc.3, `lockedWrite()`, relay poll interval 50 ms, 2 workers; consumers: 4 in one group (`run8-e`), 2 before |

## Runs

| Directory | Command | What it backs |
|---|---|---|
| `run7-durable/a` | `./gradlew :tandem-inbox-benchmark:loadTest --args="--out=<dir>"` | Every `I*` figure of the guide, with `b` and `c`; the CPU of §6; `I4`, `I6`, `I7`. Its `E*` rows ran with two consumers and are not quoted. |
| `run7-durable/b` | the same with `--reverse I1,I2,I3,I5,E1` | The second replicate, the variants drained in the opposite order. Its `dup100-plain` drain was disturbed (p99 9.1 ms, twice the CPU of the other runs) and is left out of the figures. |
| `run7-durable/c` | the same with `I1,I2,I3,I5,E1` | The third replicate, in the order of `a`. |
| `run8-e/a` | the same with `E1,E2,E3,E4`, after the chain moved to four consumers | `E1` to `E4` of the guide; `trace-example.json` is the trace of one event, `E4`. |
| `run8-e/b`, `c` | the same with `E1` | The other two replicates of `E1`. |
| `run8-e/probe` | `E1 --probe`, four consumers | The attribution of the tail: the wait events of every second (`e1-probe.csv`) and `postgres.log`. |
| `run8-e/diagnosis-two-consumers` | `E1 --probe`, two consumers | Why the chain moved to four consumers: records waiting up to 600 ms in a polled batch, the consumers at the offered rate. |
| `run1/` | `./gradlew :tandem-inbox-benchmark:loadTest --args="--out=<dir>"` | Withdrawn (`fsync=off`), as every row below. Every scenario, I1 to I7 and E1 to E4. |
| `run2/`, `run3/` | the same with `I1,I3,I5` | The spread of the overhead, duplicate and processed table rows. |
| `run4-cpu/` | `./gradlew :tandem-inbox-benchmark:loadTest --args="--out=<dir> I1,I2,I3,I4,I5,E1"` (same host, same configuration, after the harness gained its CPU rows and `timeseries.csv`) | The CPU of the performance chapter: `cpu.*` rows per variant (harness JVM, PostgreSQL, Kafka) and `timeseries.csv`, one line per second for the whole run. Its throughput is close to run1 to run3. **Its `E1` rows are not representative**: the load driver of `E1` then wrote the four events of an order back to back, so they waited for each other on the lock of `lockedWrite()`; at 500 events per second it was at its own limit and fell behind (p50 4.9 s). Fixed before `run5-e1/`. The latency of the guide is run6's. |
| `run5-e1/a`, `b`, `c` | the same with `E1`, three times, after the fix of the load driver (the events of an order spread over 256 orders in flight) and with the second latency, from the relay's publish | Superseded by run6: the outbox had no statistics until autovacuum analyzed it (see below), so the p99 depended on when that happened (228 ms to 7.7 s). |
| `run6-e1/a`, `b`, `c` | the same with `E1`, three times, after `E1` analyzes the outbox early in its warm up | Withdrawn (`fsync=off`). |
| `run6-e1/probe` | the same with `--probe` | A run with the diagnosis: `e1-probe.csv` (one line per second: the latency of each stage, the outbox, autovacuum, checkpoints, WAL, GC, the wait events of PostgreSQL) and `postgres.log`. |
| `run6-e1/diagnosis-before` | `E1 --probe` before the fix; `e1-plans.txt` is the plan of the claim every 10 s, from a temporary addition to the probe; `e1-probe-with-analyze.csv` is a run with only an `ANALYZE` added three seconds in | How the tail of the outbox without statistics was attributed (below); the diagnosis holds with `fsync` on, the plan does not depend on it. |

**The tail of `E1`, with `fsync=off`.** Before run6, the p99 of `E1` went from 88 ms to 7.7 s between runs on the same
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
each effect applied exactly once. `run4-cpu/`, `run7-durable/` and `run8-e/` also hold `timeseries.csv`
(`elapsed_s,scenario,variant,harness_cpu_cores,postgres_cpu_cores,kafka_cpu_cores,records_done`).

## Headlines

From `run7-durable` and `run8-e`; each range is three runs with the variants alternated.

- **Overhead** (I1): the inbox costs 16% to 24% of the throughput of a handler that does two statements and
  a durable commit, and 0.57 to 0.70 ms at p50 per event: one more round trip to PostgreSQL. The adapters
  (Micrometer, MDC, OpenTelemetry) add 0 to 4 points more. With `fsync=off` (`run1` to `run3`) the same
  share was 25% to 32%: a commit that does not wait for the disk makes the baseline look faster.
- **Order**: the baseline ran at 1662 per second when drained first and 1499 when drained last; the
  inbox at 1254 to 1263 either way.
- **Spring** (I2): the annotation tier and the plain tier are within 2.5% of each other, either way.
- **Duplicates** (I3): with the plain form a full re read runs at 1568 to 1603 per second against 1279 to
  1320 for new events. The guarded form re reads at 2096 to 2203 (a duplicate writes no WAL, so its commit
  does not wait for the disk) and reads new events at 1235 to 1242, with 14% more CPU. **The plain form
  stays** for new events, the normal case.
- **Growth** (I4): 10 million marks take 1.26 GB of table and 0.97 GB of index; throughput and p99 of the
  write do not change from 10 thousand to 10 million marks.
- **Against a processed table** (I5, I6): the processed table is 5% to 16% faster here and 10% to 17%
  cheaper in CPU (cause not isolated). With orders of 4 events, 20 thousand orders a day and a 7 day
  retention on the processed table, the marks overtake it in week 6.
- **End to end** (E1, four consumers): p50 31 to 32 ms at 500 events per second from the producer's write,
  15 to 18 ms from the relay's publish; p99 79 to 186 ms, p99.9 109 to 275 ms. The tail is the wait on the
  WAL that the producer's and the consumer's databases share in one PostgreSQL (`run8-e/probe`). With two
  consumers the chain queued (`run7-durable`: p50 56 ms to 3.1 s). Through a relay failover, a consumer
  crash and a 10 s broker pause (E2), 35 thousand events had 35 thousand effects, 1 duplicate discarded;
  with two consumers crashed nine times (I7), 30 thousand effects and 288 duplicates discarded. The 20
  reorders injected in E3 gave an `order_violation.count` of 20.
- **CPU** (run7-durable/a): per thousand events the inbox costs 1131 ms of CPU against 827 ms for the
  baseline (+37%), almost all of the extra in PostgreSQL (251 of the 304 ms more). End to end, PostgreSQL
  spends 3.2 to 3.7 s per thousand events, most of it on the producer's side.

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
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/a"
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/b --reverse I1,I2,I3,I5,E1"
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/c I1,I2,I3,I5,E1"
```

Prepare the host first ([LLD-benchmark §7](../../LLD-benchmark.md#7-rules-from-tandems-runs)).
