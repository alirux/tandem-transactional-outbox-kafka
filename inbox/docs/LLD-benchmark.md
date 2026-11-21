# Tandem Inbox: `tandem-inbox-benchmark` LLD

**Version:** 0.1 (draft)  
**Module:** `tandem-inbox-benchmark` (under `tools/`, not published) · package
`com.codingful.tandem.inbox.benchmark`  
**Depends on:** `tandem-inbox-core`, `tandem-inbox-jdbc`, `tandem-inbox-kafka`, `tandem-inbox-spring`,
`tandem-inbox-spring-kafka`, `tandem-inbox-micrometer`, `tandem-inbox-tracing-otel`, `tandem-inbox-test`
(project dependencies); a released Tandem (catalog `tandem`, with `tandem-tracing-otel` for `E4`); HdrHistogram, HikariCP, Testcontainers,
Spring Boot (the latest line of the catalog), the OpenTelemetry SDK  
**Increment:** 5 ([HLD §6](HLD.md#6-increments))  
**Implements:** [HLD-benchmark](HLD-benchmark.md)

Decisions only; the reasoning is in [background.md §25](background.md#25-the-low-level-design-of-increment-5).
Modelled on Tandem's `tools/tandem-benchmark` (`../tandem/docs/LLD-benchmark.md`), with the lessons of
its results kept as rules (§7). The other half of increment 5: [LLD-release](LLD-release.md).

## 1. Build

- A new directory `tools/` for modules that are neither libraries nor examples, as Tandem's; flat project
  path `:tandem-inbox-benchmark`. Out of the BOM, of publishing and of the javadoc convention, like the
  examples (`unpublishedModules` of the root build).
- **JDK 25 toolchain** for this module only: virtual threads for the driver, no pinning on blocking JDBC
  (JEP 491). The libraries stay on 17; nothing here is published.
- Catalog additions: `hdrhistogram` 2.2.2, `hikaricp` 5.1.0 (Tandem's versions), the Spring Boot
  dependencies of the `spring-boot-v4` line for the Spring scenarios.
- Tandem is the released artifact of the catalog, never `../tandem`. The package of the scenarios that
  stand for the consumer imports no `com.codingful.tandem.*` class outside `com.codingful.tandem.inbox`,
  as the examples (a test checks it).
- **The guarded form** of the conditional write is reached through a class of the benchmark placed in
  `com.codingful.tandem.inbox.jdbc` (`BenchmarkStores.guarded(ConnectionSource)`), which calls the package
  private constructor of `JdbcMarkStore` ([LLD-jdbc §3](LLD-jdbc.md#3-jdbcmarkstore)). The library gains no
  public type for it.
- Tasks: `loadTest` (JavaExec, `--args` as §3); `test` (unit, no Docker); `integrationTest`, the smoke run
  of every scenario (§6), part of `check`.

## 2. Environment

- `BenchmarkEnvironment` (AutoCloseable): one PostgreSQL container (`postgres:16-alpine`, the image of
  `TandemInboxTestContainer`), one Kafka container (`apache/kafka:3.9.1`, the examples' image, KRaft, single
  broker), started once per run. HikariCP pools, sized by `--connections` (default 16).
- PostgreSQL is not tuned: default configuration, durable. Tuning would measure the tuning. Its command line
  sets `fsync`, `synchronous_commit` and `full_page_writes` on (Testcontainers' `PostgreSQLContainer` sets
  `fsync=off` otherwise), and `BenchmarkEnvironment.settings()` reads them back with the WAL, checkpoint
  and memory settings; a value other than `on` fails the start (§7).
- Two databases in the one container, as the examples: `orders` for Tandem's outbox (end to end only) and
  `billing` for the consumer: the marks, the effect, the classic inbox table.
- **The effect** (every scenario): `UPDATE bench_balance SET amount = amount + ? WHERE customer = ?` then
  `INSERT INTO bench_effect (source, stream, subject, event_id) ...`, in the transaction of the inbox. The
  second table is the ledger of applied effects: it is how correctness is counted (§5), and its primary key
  `(source, stream, subject, event_id)` makes an effect applied twice a failure, not a number.
- Topics have 16 partitions; the record key is the aggregate id, as Tandem's relay.
- Between scenarios the tables are truncated and each scenario uses its own topic and consumer group,
  named after its id. Aggregate ids are namespaced by scenario. The balances, refilled after each
  truncation, are analyzed at once (§7).

## 3. Runner

- `LoadTestRunner.main`: `[--smoke] [--duration=s] [--warmup=s] [--rate=events/s] [--aggregates=n]
  [--connections=n] [--out=dir] [--probe] [--reverse] [IDS]`. Unknown options are refused. `IDS` is a comma
  separated list of scenario ids (§4), all by default. `--reverse` makes the scenarios that compare variants on
  one topic (`I1`, `I2`, `I3`, `I5`) drain them in the opposite order (§7).
- The first line printed is the whole configuration, the second the state of the host (`HostState`, also
  written to `host-state.txt` with the busiest processes, and again at the end of the run), the third the
  settings of PostgreSQL read from `pg_settings`; the run fails before any scenario when PostgreSQL is not
  durable (§7). Each scenario prints `--- Running <id> ---`, then one
  `PASS|FAIL <id>: <summary>` line; an exception is a `FAIL` and the run goes on. Exit code 1 when any
  failed.
- `Scenario { String id(); ScenarioResult run(ScenarioContext) throws Exception; }`;
  `ScenarioResult(String id, boolean passed, String summary, List<Row> rows)`. **`passed` is correctness
  only**: effects applied exactly once, the expected counts of violations and duplicates. Throughput and
  latency are reported, never judged, so a slow laptop still passes.
- **Results**: besides the log, each scenario writes `results.csv` rows to `--out` (default
  `build/benchmark/<timestamp>/`): `scenario,variant,metric,value,unit`. Runs that back a published number
  are copied to `docs/benchmark-results/<date>-<topic>/` with the log, the CSV and a README stating the
  host and the command.
- **CPU rows**: every drain and `E1` adds, over its measured window (warm up excluded), `cpu.harness`,
  `cpu.postgres`, `cpu.kafka` in core seconds (`core-s`), the same per thousand events
  (`cpu.<x>.per_1k`, milliseconds of CPU per 1000 events, unit `ms/1k events`), `cpu.total.per_1k`, and
  the window it was measured over (`cpu.window`, `cpu.events`). The harness is the JVM's
  `getProcessCpuTime`; the two containers are read from the Docker API (`statsCmd` stream of
  Testcontainers' `DockerClient`, `cpuStats.cpuUsage.totalUsage`), interpolated at the instants of the
  window, so the window is that of the records and not of a call.
- **`timeseries.csv`**: besides `results.csv`, a sampler writes one line per second for the whole run:
  `elapsed_s,scenario,variant,harness_cpu_cores,postgres_cpu_cores,kafka_cpu_cores,records_done`. The
  scenarios only label it; it feeds the CPU charts of the guide (`docs/benchmark-results/render-charts.py`).
- **`--probe`** (diagnosis only, `E1`): `E1Probe` writes `e1-probe.csv`, one line per second: the latency
  of the events applied in that second, split by stage (end to end; from the relay's publish; the
  producer's share, their difference; the delivery from the publish to the consumer's poll; the wait in the
  polled batch; the transaction; the offset commit), the outbox (pending rows, the age of the oldest, live
  and dead tuples, autovacuums), the dead tuples and autovacuums of `billing`, checkpoints, WAL, the GC time
  of the harness, and the wait events of PostgreSQL's active backends sampled five times a second. It turns
  on `log_autovacuum_min_duration = 0` and `log_checkpoints`, and writes the log of PostgreSQL to
  `postgres.log` at the end. It adds about ten small queries a second on connections of its own, so
  published figures come from runs without it.

## 4. Scenarios

Ids `I*` for the inbox alone ([HLD-benchmark §2](HLD-benchmark.md#2-the-inbox-alone)), `E*` end to end
([§3](HLD-benchmark.md#3-end-to-end-with-tandem)).

### 4.1 Two ways of driving the load

- **Drain** (the overhead rows): the driver fills the topic first, through a plain `KafkaProducer` with
  the CloudEvents headers Tandem writes (`ce_id`, `ce_source`, `ce_subject`, `ce_type`, `ce_specversion`,
  `ce_time`, 128 byte JSON payload), then the consumer under test drains it as fast as it can. Measured:
  throughput (records per second over the drain, warm up excluded) and the **service time** of one record,
  from the start of its transaction to its commit, in an HdrHistogram (`Recorder`, 3 significant digits,
  ceiling 10 s). A drain has no arrival schedule, so there is no coordinated omission to correct: it
  measures the cost, which is what the overhead rows compare.
- **Paced** (the latency rows of §4.3): an open model. The producer sends at a fixed rate; each send has an
  intended time `t0 = start + n / rate`, and the latency of the event is `commit on the consumer - t0`,
  recorded in an HdrHistogram. A late send counts its delay: no coordinated omission. The rate is below
  the ceiling measured by the drain, stated with the result.
- **CPU** is measured in the same windows as throughput, per variant. In a drain the topic was filled before
  the window, so the harness's CPU is the consumer's (the handler, the driver threads, the Kafka client);
  in a paced run (`E1`) the harness also holds the load driver and Tandem's relay. The containers' CPU
  covers the whole Docker VM's share of PostgreSQL and Kafka, including their background work.
- Warm up: the first `--warmup` seconds (default 20, smoke 1) of every run are recorded into a histogram
  that is discarded.

### 4.2 The inbox alone

| Id | Variants | Measures | Passes when |
|---|---|---|---|
| `I1` | `baseline` (the effect, no inbox); `inline` (`MarkInbox` on `JdbcMarkStore`, plain form); `inline-observed` (the same with `MicrometerInboxMetrics` on a `SimpleMeterRegistry`, the MDC recorder and an `OtelInboxSpanRecorder` on an SDK with a no-op exporter) | Drain throughput and service time p50/p99 of each, overhead in % against `baseline` | Every record has its effect once. |
| `I2` | `spring-plain` (`@KafkaListener` calling `Inbox.apply` inside `@Transactional`); `spring-annotation` (`@TransactionalInbox`) | The same, on Spring Boot with `spring-kafka`, `DataSourceTransactionManager` | Every record has its effect once. |
| `I3` | Duplicate ratio 0%, 10%, 100% × plain and guarded form | Drain throughput and service time; for 100%, a second consumer group re-reads the whole topic after a first drain | Effects once; `duplicates` equals the duplicates sent; `order_violation.count` is 0 on the full re read. |
| `I4` | Marks pre-seeded to 10 thousand, 100 thousand, 1 million, 10 million rows (`INSERT ... SELECT generate_series`), then a drain over that population | Table and index size (`pg_relation_size`, `pg_indexes_size`), service time p50/p99 per size | Effects once. |
| `I5` | `marks` against `processed` (the classic inbox: `INSERT INTO bench_processed (event_id, ...) ON CONFLICT DO NOTHING`, then the effect), both draining the same records | Throughput and service time of both; size of each table after the drain; the cost of the cleanup (`DELETE ... WHERE received_at < now() - retention` in batches of 10 thousand) | Effects once with both. |
| `I6` | Short lived aggregates: orders of 4 events, a simulated day of traffic repeated for 8 weeks with a 7 day retention on `processed` | Per simulated week: rows and bytes of the marks, rows and bytes of `processed` after its cleanup; the week the marks overtake it | The counts match the arithmetic (one mark per order, 7 days of events in `processed`). |
| `I7` | Two consumers in one group under a paced load; one is killed (closed without committing, its transaction abandoned) every few seconds and restarted | Effects counted at the end against the events sent | Every event has its effect exactly once; duplicates are discarded. |

- `I6` simulates time: the clock of `processed` is a column the driver sets, and a day is a fixed number of
  orders (`--aggregates` per day, default 20 thousand). Weeks of real traffic are not needed to measure two
  sizes that grow by rule.
- Sizes are read after `VACUUM (ANALYZE)` of the table, so dead tuples of the cleanup are not counted as
  growth.

### 4.3 End to end with Tandem

A producer writes with Tandem's `JdbcOutboxRepository` (`lockedWrite()`, as the examples), Tandem's
`WorkerPool` and `KafkaRelay` publish, the consumer applies with `MarkInbox`. All in one JVM, so one clock.

| Id | Measures | Passes when |
|---|---|---|
| `E1` | Paced load: latency from the producer's commit to the consumer's commit, p50, p99, p99.9, and from the relay's publish (the record's timestamp) to the consumer's commit (`latency.from_publish`); throughput of the chain. | Effects once. |
| `E2` | The same load through three faults, one after the other: the relay stopped and a second one started (a failover that republishes what was in flight); the consumer killed after a commit, before its offset; the broker paused (`docker pause`) for 10 s. | Effects counted at the end equal the events written, each once; duplicates are discarded. |
| `E3` | An unserialized producer, on purpose: for `K` aggregates (default 20), two transactions write without `lockedWrite()`, the first holds its commit until the second's event has been applied, then commits. | `order_violation.count` on the consumer equals `K` (policy `discard`); every other event once. |
| `E4` | Tracing on: Tandem's span on the producer and `OtelInboxSpanRecorder` on the consumer, both on one SDK with an in memory exporter. | One trace id from the producer's write to the consumer's span; the spans of one event are written to `trace-example.json` in the output directory, as the published example. |

- The writers of `E1` and `E2` interleave 256 orders of 4 events: event `n` belongs to order
  `(n / 1024) * 256 + n % 256`, so the events of an order are 256 writes apart and consecutive writes never
  wait for each other on the lock of `lockedWrite()`. Writing an order's events back to back made the
  driver its own bottleneck at 500 events per second.
- `E1` analyzes the outbox three seconds into its warm up (`BenchmarkEnvironment.analyzeOrders()`): the
  reset truncates it and leaves it without statistics, and until the first `ANALYZE` PostgreSQL claims
  with a bitmap scan of the index of pending rows. A bitmap scan never marks the entries of delivered rows
  as dead, so each claim walks every row delivered since the reset, and the relay falls behind by up to
  seconds until autovacuum analyzes the table, at a moment set by its one minute cycle. With statistics the
  claim is an index scan, which marks them and skips them after. An outbox in production has its
  statistics.
- `E1` to `E4` run four consumers in one group (§8, decision 15). They shorten the relay's row lease (20 s) and delivery timeout (15 s), so that the failover of
  `E2` takes seconds.
- `E3` uses Tandem's outbox without `lockedWrite()` and two connections: the ids are allocated in the order
  of the inserts, the commits are reversed on purpose. The test holds the first commit with a latch on the
  consumer's ledger, so the reorder happens every time and is counted exactly.

## 5. Correctness

- **The ledger**: `bench_effect` with a primary key on the event's identity. An effect applied twice fails
  its transaction on the key; the scenario counts those failures (expected 0) and the rows (expected one
  per distinct event sent).
- **The balance**: the sum of `bench_balance` equals the sum of the amounts of the distinct events sent.
- The counts of the inbox come from a `RecordingMetrics` (`tandem-inbox-test`): applied, duplicates,
  violations; the scenario compares them with what the driver injected.
- The checks wait for the consumer to catch up, bounded (default 60 s), before counting.

## 6. Smoke run

- `SmokeLoadTest` (`@Tag("integration")`): one environment for the class, one test per scenario, the
  `--smoke` sizes (2 seconds, a few thousand records, `I4` up to 100 thousand marks, `I6` 2 weeks). It
  asserts `passed`, never a number.
- Part of `check`, so the harness cannot rot: a change to a library that breaks a scenario fails the build.

## 7. Rules from Tandem's runs

Tandem's own load tests, and a comparison of Tandem with a CDC pipeline and two polling libraries (with three correction notices), each found a way a benchmark
on a laptop misleads. The rules below hold each of them.

- A number published from a host that is not the reference host says so. Throughput on a laptop or a
  burstable instance is not a property of the library; overhead in % against the baseline of the same run,
  and latency at a fixed rate, are what travel.
- Every published number has its raw run archived; the guide quotes the archive, never a hand copy.
- State is reset between scenarios; every scenario has its own topic, group and aggregate namespace.
- Bounded memory in the driver: the expected set is a counter per aggregate, not a set of events.
- Drain and catch up timeouts are capped independently of `--duration`.
- Tables are analyzed before they are measured: fresh statistics keep the planner on the plan a real
  database uses (Tandem's LLD-benchmark §6.5 analyzes each seeded state in the foreground). A truncated
  table left to autovacuum gets its statistics at a moment that changes from run to run.
- A tail is attributed before it is published: `--probe` puts each slow second next to what PostgreSQL,
  the relay and the consumers did in it.
- PostgreSQL is durable, and every run proves it. Testcontainers starts it with `fsync=off`; the comparison
  ran its first four sessions that way by mistake and withdrew them. The environment sets `fsync`,
  `synchronous_commit` and `full_page_writes` on the command line, reads them back from `pg_settings` before
  anything runs and fails otherwise; the log prints them with the WAL, checkpoint and memory settings.
- The configuration in force is read, not assumed: the comparison ran a CDC connector for seven sessions with an
  offset flush the image had overridden. What the log prints comes from the running system (`pg_settings`,
  `docker info`), not from the arguments.
- The variants of a comparison alternate. One run drains them in their order, `--reverse` in the opposite
  one; the replicates of a session run back to back as A B, B A, A B, so that the first drain's colder
  caches and any drift of the host fall on every variant. The figure of a variant is the range over the
  replicates, never one drain.
- The host is prepared and recorded. On a Mac swap, Spotlight indexing and `knowledgeconstructiond` moved
  the comparison's figures by more than the differences it measured. Before a session: close what is not
  needed, `sudo mdutil -a -i off`, `launchctl disable gui/$(id -u)/com.apple.knowledgeconstructiond` and
  `killall knowledgeconstructiond`, nothing else running. Every run writes `host-state.txt` (swap,
  indexing, the busiest processes, Docker's VM) at its start and end; a run visibly disturbed by the host is
  left out of the figures and named in the archive.
- Differences within the spread of the replicates are not findings. On this host about 10 to 15% between
  replicates of the same drain; a smaller difference is reported as the same.
- A duplicate is counted where it is made. The comparison counted test consumer re reads after a broker
  pause as messages written twice. Here every duplicate is what the consumer under test discarded, and the
  archive says what produced it (a crash before an offset commit, a rebalance, a relay re send), not more.

## 8. Decisions to confirm

Taken during the LLD of increment 5 without the user's confirmation:

1. The module under `tools/`, a new directory, as Tandem's.
2. The overhead rows by draining a pre-filled topic (service time, no schedule), the latency rows by an
   open model with the intended time as `t0`.
3. `I6` simulates time instead of running for weeks, and measures sizes after a `VACUUM`.
4. The guarded form reached through a benchmark class in the package of `tandem-inbox-jdbc`.
5. The Spring scenarios on the Boot 4 line only.
6. The Spring Boot 4 BOM aligns the whole classpath of the harness, so every scenario runs with the
   Kafka client Boot 4 manages (4.2.x), not the floor of the libraries (3.9).
7. `E1` counts its latency from the intended time of the producer's write, carried in the payload, to the
   consumer's commit: the producer's own commit is inside that interval, and a late write counts its delay.
8. The drains count the outcomes returned by `apply`; `RecordingMetrics` only where a count of the inbox
   is compared with an injected one (`I7`, `E*`), since it keeps every latency in memory.
9. The reference host for the first results is the maintainer's Mac, stated as not a reference host;
   the open question of [HLD-benchmark §5](HLD-benchmark.md#5-open-questions) stays open.
10. CPU from a statistics stream per container, interpolated at the window's instants, instead of a
    `docker stats` call per sample: a one-shot call takes about a second to answer, which would put a hole
    in the window. `I2` (a Spring context runs its own listener), `I6` (simulated time), `I7` and `E2` to `E4` have no CPU rows.
11. `E1` analyzes the outbox once, early in the warm up, instead of leaving it to autovacuum: the plan of a
    production outbox, and a run that does not depend on when autovacuum's cycle falls. The other `E*`
    scenarios measure correctness, not latency, and keep the plain reset.
12. **Confirmed by the user (2026-11-21).** PostgreSQL is durable (`fsync`, `synchronous_commit`,
    `full_page_writes` on, checked at start): the defaults a production database runs with. The first runs, with the `fsync=off` of Testcontainers, are withdrawn
    and kept in the archive as superseded. A durable commit prices the disk of Docker's VM, which a
    reference host would price differently: one more reason the throughput is the host's, while the
    overhead against the baseline compares drains that pay the same commit.
13. Three replicates of every comparison and of `E1` in one session, alternated (forward, `--reverse`,
    forward), and one replicate of the scenarios that compare nothing (`I4`, `I6`, `I7`, `E2` to `E4`), whose figures are
    sizes and counts.
14. `HostState` records the host from inside the harness (best effort, a missing command is noted), instead
    of a session script beside it: a run started by hand is recorded too.
15. The consumers of the chain (`E1` to `E4`) are four, as many as a drain, instead of two. With durable
    commits a consumer transaction takes about 4 ms, so two consumers apply about 500 events a second, the
    rate of `E1`: the first durable runs measured their queue (p50 56 ms to 3.1 s, records waiting up to
    600 ms in a polled batch, `e1-probe.csv`), not the chain. `I7` keeps two: it counts, it does not time.
