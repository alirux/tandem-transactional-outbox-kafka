# tandem-benchmark

The load and performance harness: it drives Tandem through its real APIs against real PostgreSQL and
Kafka containers and measures throughput and commit to acknowledgement latency. It is not published.

## Documentation

- [Performance and Sizing](../../guide/performance-and-sizing.md): the results and how to measure on your
  own hardware.
- [HLD-load-testing](../../docs/HLD-load-testing.md) and [LLD-benchmark](../../docs/LLD-benchmark.md):
  the plan, the scenarios and how to run them.

## Live dashboards

Two demos show the relay's signals on a real Grafana. Both need Docker, and the first run pulls the images.

```bash
./gradlew :tandem-benchmark:metricsDashboardDemo
```

Metrics, through Micrometer and Prometheus, in nine scripted phases: no relay running, a drain, steady load, a
failing aggregate, two unserialized writers to one aggregate, a second instance joining, a worker of that
instance stuck without crashing, a crash with rows in flight, recovery. The dashboard stays open until you press
Enter; `--args="--hold=<seconds>"` closes it by itself. What each panel means is in
[LLD-benchmark §6.3](../../docs/LLD-benchmark.md).

```bash
./gradlew :tandem-benchmark:tracingDashboardDemo
```

Traces, through OpenTelemetry and Tempo: one trace from the write, through the wait in the outbox and
`tandem.relay.publish`, to the consumer. Which spans are the product's and which are the demo's stand-ins is in
[LLD-benchmark §6.4](../../docs/LLD-benchmark.md).
