# tandem-inbox-benchmark

The load and correctness harness of Tandem Inbox: the overhead of the inbox, the cost of discarding, the
growth of the mark table against a processed messages table, crash and rebalance under load, and the whole
chain with Tandem. Not published.

- **Artifact**: none. It is a tool, outside the BOM and the libraries' publishing and javadoc conventions.
- **Dependencies**: every `tandem-inbox-*` module as a project dependency; a released Tandem (the `tandem`
  version of the catalog, from Maven Central, never the outbox's working tree) for the producer side of the end to end
  scenarios; Spring Boot 4 for `I2`; HdrHistogram, HikariCP, Testcontainers and the OpenTelemetry SDK.
  JDK 25 toolchain, for this module only.
- **Design**: [HLD-benchmark](../../docs/HLD-benchmark.md), [LLD-benchmark](../../docs/LLD-benchmark.md).

## What is inside

| Type | Role |
|---|---|
| `LoadTestRunner` | The entry point: strict argument parsing (`RunConfig`), one `PASS` or `FAIL` line per scenario, exit code 1 when any failed. |
| `BenchmarkEnvironment` | PostgreSQL or MySQL (`Database`; two databases, `orders` and `billing`, durable: the start fails otherwise) and Kafka in Docker, HikariCP pools, the schemas. |
| `HostState` | `host-state.txt` at the start and end of a run: swap, Spotlight indexing, the busiest processes (applications only as a total, never by name), Docker's VM. |
| `Drain`, `DrainMeter`, `Processors` | The drain driver of the overhead rows: a filled topic read as fast as possible, service time in an HdrHistogram. |
| `Pacer`, `PacedWriters`, `ConsumerGroup` | The paced driver, an open model with the intended time as `t0`; consumers in a group that can be crashed. |
| `Effect`, `Ledger` | The effect of every scenario and the correctness ledger (`bench_effect`, `bench_balance`). |
| `ResultsWriter` | `results.csv`: `scenario,variant,metric,value,unit`. |
| `CpuUsage`, `ContainerCpu`, `Timeline` | The CPU of the harness JVM, of the database and of Kafka (Docker API) over each measured window, as `cpu.*` rows of `results.csv`, with the peak memory of the database; and `timeseries.csv`, one line per second for the whole run. |
| `scenario.*` | `I1` to `I9` (the inbox alone) and `E1` to `E4` (end to end), listed by `Catalogue`. |
| `producer.*` | The only package that names Tandem's classes: the outbox write and the relay. A test checks that no other one does. |
| `jdbc.BenchmarkStores` | Reaches the guarded form of the conditional write, in the package of `tandem-inbox-jdbc`. |

## How it is used

Docker is the only prerequisite. From the repository root:

```bash
./gradlew :tandem-inbox-benchmark:loadTest --args="--smoke I1,I3"
./gradlew :tandem-inbox-benchmark:loadTest --args="--duration=10 --warmup=2 I1,I3"
```

Options: `[--smoke] [--database=postgres|mysql] [--duration=s] [--warmup=s] [--rate=events/s] [--aggregates=n] [--connections=n]
[--out=dir] [--probe] [--reverse] [IDS]`, with `IDS` a comma separated list of `I1` to `I9`, `E1` to `E4` (all by
default). `--reverse` drains the variants of `I1`, `I2`, `I3` and `I5` in the opposite order, for alternated
replicates. `--probe` adds the diagnosis of `E1` (`E1Probe`: `e1-probe.csv`, the latency of each stage next to
what PostgreSQL did, second by second, and `postgres.log`); it adds load of its own, so published figures
come from runs without it ([LLD-benchmark §3](../../docs/LLD-benchmark.md#3-runner)).
`--database=mysql` runs the `I*` scenarios on MySQL 8.4; `E*` need Tandem's outbox, on PostgreSQL.
Unknown options are refused. The rows go to `build/benchmark/<timestamp>/results.csv` of this module, or
to `--out`, next to `timeseries.csv` (cores and memory of the harness, the database and Kafka every second). `PASS` and `FAIL` judge correctness only (effects applied exactly once, the expected counts of
duplicates and violations); throughput and latency are reported, never judged. A drain handles
`duration` thousand records (at least 5 thousand; 3 thousand with `--smoke`).

Before a session that backs a published number, prepare the host as
[LLD-benchmark §7](../../docs/LLD-benchmark.md#7-rules-from-tandems-runs) says (swap low, Spotlight indexing and
`knowledgeconstructiond` off, nothing else running) and run the comparisons three times, alternated:

```bash
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/a"
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/b --reverse I1,I2,I3,I5,E1"
./gradlew :tandem-inbox-benchmark:loadTest --args="--out=$PWD/build/benchmark/c I1,I2,I3,I5,E1"
```

Correctness on MySQL over a long run, with faults all the while:

```bash
./gradlew :tandem-inbox-benchmark:loadTest --args="--database=mysql --duration=4200 --rate=200 --aggregates=2000 I9"
```

What each scenario measures, and the rules for publishing a number, are in the
[LLD](../../docs/LLD-benchmark.md). A number from a laptop says so: overhead in percent against the
baseline of the same run, and latency at a fixed rate, are what travel.

## Tests

The unit tests (arguments, the pacer, the CSV writer, the CPU arithmetic, the arithmetic of `I6`, the imports) run without
Docker. The smoke test runs every scenario at the `--smoke` sizes against containers, on both databases, and asserts `passed`. `-Ptandem.inbox.test.mysql=false` leaves MySQL out, `=only` PostgreSQL.

```bash
./gradlew :tandem-inbox-benchmark:test
./gradlew :tandem-inbox-benchmark:integrationTest
```
