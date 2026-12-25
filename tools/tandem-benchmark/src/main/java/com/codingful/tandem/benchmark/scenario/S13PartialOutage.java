package com.codingful.tandem.benchmark.scenario;

import com.codingful.tandem.benchmark.AggregateSelector;
import com.codingful.tandem.benchmark.BenchmarkConfig;
import com.codingful.tandem.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.benchmark.ContainerUsage;
import com.codingful.tandem.benchmark.CorrelationConsumer;
import com.codingful.tandem.benchmark.KafkaClusterHarness;
import com.codingful.tandem.benchmark.LagProbe;
import com.codingful.tandem.benchmark.LatencyRecorder;
import com.codingful.tandem.benchmark.LatencySnapshot;
import com.codingful.tandem.benchmark.LoadGenerator;
import com.codingful.tandem.benchmark.MetricsExporter;
import com.codingful.tandem.benchmark.RelayReadings;
import com.codingful.tandem.jdbc.WorkerPool;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * S13, partial broker outage (LLD-benchmark §8.6): some partitions stop answering while one stays healthy. The question
 * is what the healthy one sees meanwhile, and how the backlog of the others drains once they are back.
 *
 * <p>Two cells, each drained before the next. In {@code silent} two brokers of three are frozen throughout. In
 * {@code flapping} one is frozen throughout and the other comes and goes, with a new aggregate for every event: no row
 * waits for its predecessor, so every one of them is a candidate for the claim.
 *
 * <p>Each group of partitions has its own generator, consumer and recorder. The figures are sampled in windows, printed
 * as they close, because a slowdown of a minute disappears in those of a whole run.
 *
 * <p>The relay reports to an exporter of its own, so each window also shows what its meters said, next to what the
 * consumers saw, and a Prometheus can scrape the run while it lasts.
 */
public final class S13PartialOutage implements Scenario {

    private static final double NOMINAL_RATE_PER_SECOND = 800.0;
    private static final int AGGREGATES_PER_PARTITION = 200;

    private static final int SILENT_BROKER = 2;
    private static final int SECOND_FAULTY_BROKER = 3;

    private static final Duration NOMINAL_SILENT_OUTAGE = Duration.ofSeconds(40);
    // A partition counts as stopped only after a second of silence, so an outage cannot shrink with the run for ever.
    private static final Duration SHORTEST_SILENT_OUTAGE = Duration.ofSeconds(5);
    private static final Duration SHORTEST_FLAPPING_OUTAGE = Duration.ofSeconds(10);

    private static final Duration FLAP_FROZEN = Duration.ofSeconds(3);
    private static final Duration FLAP_ANSWERING = Duration.ofSeconds(2);

    /** Also how often the relay reads its gauges, its own default, so that every window has a fresh reading. */
    private static final Duration LONGEST_WINDOW = Duration.ofSeconds(10);
    private static final Duration DRAIN_BOUND = Duration.ofMinutes(10);
    private static final Duration DRAIN_POLL = Duration.ofMillis(500);

    /** Spare ids over what the offered rate asks for; running out would stop the load without a word. */
    private static final double ID_HEADROOM = 1.2;

    @Override
    public String id() {
        return "S13";
    }

    @Override
    public boolean needsCluster() {
        return true;
    }

    /** One fault: what the second faulty broker does, which population it meets, and for how long. */
    record Cell(String name, boolean flapping, Duration outage) {

        /** Half the outage at most, so that even a short one is sampled while it lasts. */
        Duration window() {
            return ScenarioSupport.minDuration(LONGEST_WINDOW, outage.dividedBy(2));
        }
    }

    /** The two cells, sized by {@code --outages=} when it names exactly two and by the run's duration otherwise. */
    static List<Cell> cellsFor(BenchmarkConfig cfg) {
        Duration silent = ScenarioSupport.maxDuration(SHORTEST_SILENT_OUTAGE,
                ScenarioSupport.minDuration(NOMINAL_SILENT_OUTAGE, cfg.duration().dividedBy(5)));
        Duration flapping = ScenarioSupport.maxDuration(SHORTEST_FLAPPING_OUTAGE, cfg.duration());
        if (cfg.outages().size() == 2) {
            silent = cfg.outages().get(0);
            flapping = cfg.outages().get(1);
        }
        return List.of(new Cell("silent", false, silent), new Cell("flapping", true, flapping));
    }

    @Override
    public ScenarioResult run(ScenarioContext ctx) throws Exception {
        BenchmarkEnvironment env = ctx.environment();
        if (!(env.broker() instanceof KafkaClusterHarness cluster)) {
            throw new IllegalStateException("S13 needs an environment on the cluster, got broker:"
                    + ctx.config().broker());
        }
        if (!ctx.config().outages().isEmpty() && ctx.config().outages().size() != 2) {
            System.out.println("S13: --outages= does not name two outages, one per cell; using its own");
        }
        List<CellResult> results = new ArrayList<>();
        List<Cell> cells = cellsFor(ctx.config());
        Duration shortestWindow = cells.stream().map(Cell::window).min(Duration::compareTo).orElseThrow();
        try (MetricsExporter exporter = new MetricsExporter("s13")) {
            WorkerPool relay = env.newRelayInstanceOnOwnStore(
                    env.relayConfigBuilder().metricsInterval(shortestWindow).build(), exporter.metrics()).pool();
            System.out.println("S13 relay metrics at http://localhost:" + exporter.port() + "/metrics");
            relay.start();
            try {
                for (Cell cell : cells) {
                    CellResult result = new CellRun(env, cluster, ctx.config(), cell, exporter.readings()).run();
                    results.add(result);
                    System.out.println("S13 " + result.summary());
                }
            } finally {
                relay.stop();
            }
        }
        Map<String, Object> metrics = new LinkedHashMap<>();
        results.forEach(result -> result.addTo(metrics));
        return new ScenarioResult(id(), results.stream().allMatch(CellResult::passed),
                String.join("; ", results.stream().map(CellResult::summary).toList()), metrics);
    }

    private enum Phase { BEFORE, OUTAGE, DRAIN }

    /** What one group of partitions saw in a window. */
    private record GroupSample(double deliveredPerSecond, LatencySnapshot delay) {
    }

    /** One line of the printed table; a negative figure is one the host does not give. */
    private record Window(Phase phase, Map<String, GroupSample> groups, double writtenPerSecond,
                          LagProbe.Backlog backlog, double postgresCores, long postgresMegabytes,
                          LagProbe.Maintenance maintenance, double jvmCores, long heapMegabytes,
                          RelayReadings.Reading relay) {
    }

    /** The population of one broker's partitions, with everything that writes, reads and times it. */
    private static final class Group implements AutoCloseable {

        private final String name;
        private final double ratePerSecond;
        private final LatencyRecorder delays;
        private final CorrelationConsumer consumer;
        private final LoadGenerator generator;
        private long deliveredBefore;
        private long writtenBefore;

        Group(String name, int broker, BenchmarkEnvironment env, KafkaClusterHarness cluster, BenchmarkConfig cfg,
                Cell cell) {
            this.name = name;
            List<Integer> partitions = KafkaClusterHarness.partitionsOf(broker);
            this.ratePerSecond = totalRate(cfg) * partitions.size() / KafkaClusterHarness.partitionCount();
            String namespace = namespaceOf(cell) + '-' + name;
            Predicate<String> onThisBroker = id -> partitions.contains(KafkaClusterHarness.partitionFor(id));
            AggregateSelector aggregates = cell.flapping()
                    ? AggregateSelector.lifecycle(namespace, 1, 0, 1, idsFor(cfg, cell), onThisBroker)
                    : AggregateSelector.uniform(namespace, AGGREGATES_PER_PARTITION * partitions.size(), onThisBroker);
            // Seeds the aggregates, so it can fail: before anything else is open.
            this.generator = new LoadGenerator(env.dataSource(), cfg.bucketCount(),
                    Math.max(1, cfg.maxConnections() / 3), aggregates, cfg.payloadBytes(), null, cfg.wakeup());
            // At the ceiling of the other scenarios the very delays under study would be cut.
            this.delays = new LatencyRecorder(cell.outage().plus(DRAIN_BOUND));
            this.consumer = new CorrelationConsumer(cluster.newReceiverFromNow(partitions), delays, null);
        }

        private int idsFor(BenchmarkConfig cfg, Cell cell) {
            double seconds = cfg.warmup().plus(cell.outage()).toMillis() / 1000.0;
            // The constant covers the seconds a sample or a fault takes on top of the nominal length.
            return (int) Math.ceil(ratePerSecond * (seconds + 30) * ID_HEADROOM);
        }

        void start() {
            consumer.start();
            generator.start(ratePerSecond);
        }

        GroupSample sample(double seconds) {
            long delivered = consumer.receivedCount();
            GroupSample sample = new GroupSample((delivered - deliveredBefore) / seconds, delays.snapshot());
            deliveredBefore = delivered;
            return sample;
        }

        long writtenSinceLastSample() {
            long written = generator.succeeded();
            long since = written - writtenBefore;
            writtenBefore = written;
            return since;
        }

        @Override
        public void close() {
            generator.close();
            consumer.close();
        }
    }

    /** One cell from its first insert to its verification. */
    private static final class CellRun {

        private final BenchmarkEnvironment env;
        private final KafkaClusterHarness cluster;
        private final BenchmarkConfig cfg;
        private final Cell cell;
        private final RelayReadings relay;
        private final List<Group> groups = new ArrayList<>();
        private final List<Window> windows = new ArrayList<>();

        private long sampledAtNanos;
        private long jvmCpuNanos;
        private Optional<ContainerUsage> postgres;

        CellRun(BenchmarkEnvironment env, KafkaClusterHarness cluster, BenchmarkConfig cfg, Cell cell,
                RelayReadings relay) {
            this.relay = relay;
            this.env = env;
            this.cluster = cluster;
            this.cfg = cfg;
            this.cell = cell;
        }

        CellResult run() throws Exception {
            System.out.printf(Locale.ROOT, "S13 %s: %.0f events/s, outage of %ds%n", cell.name(), totalRate(cfg),
                    cell.outage().toSeconds());
            try {
                groups.add(new Group("healthy", KafkaClusterHarness.HEALTHY_BROKER, env, cluster, cfg, cell));
                groups.add(new Group("silent", SILENT_BROKER, env, cluster, cfg, cell));
                groups.add(new Group(cell.flapping() ? "flapping" : "silent2", SECOND_FAULTY_BROKER, env, cluster,
                        cfg, cell));
                startSampling();
                groups.forEach(Group::start);
                hold(Phase.BEFORE, cfg.warmup());

                long thawedAtNanos = outage();
                boolean drained = drain(thawedAtNanos);
                long drainMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - thawedAtNanos);
                return result(drained, drainMillis);
            } finally {
                groups.forEach(Group::close);
            }
        }

        /** Holds the fault while the load goes on, ends both, and says when the brokers were back. */
        private long outage() throws InterruptedException, ExecutionException {
            CountDownLatch over = new CountDownLatch(1);
            CompletableFuture<Void> flapping = CompletableFuture.completedFuture(null);
            try {
                cluster.interruptBroker(SILENT_BROKER);
                if (cell.flapping()) {
                    flapping = CompletableFuture.runAsync(() -> flapUntil(over),
                            task -> new Thread(task, "bench-flapping-broker").start());
                } else {
                    cluster.interruptBroker(SECOND_FAULTY_BROKER);
                }
                hold(Phase.OUTAGE, cell.outage());
                groups.forEach(group -> group.generator.stop());
            } finally {
                over.countDown();
                // Waited for before the thaw, or a last freeze could land after it. Its failure is thrown below.
                flapping.handle((done, failure) -> null).join();
                cluster.restoreBroker(SILENT_BROKER);
                cluster.restoreBroker(SECOND_FAULTY_BROKER);
            }
            long thawedAtNanos = System.nanoTime();
            flapping.get();   // a fault that was not applied must fail the cell, not pass for a measurement
            return thawedAtNanos;
        }

        private void flapUntil(CountDownLatch over) {
            try {
                boolean ended = false;
                while (!ended) {
                    cluster.interruptBroker(SECOND_FAULTY_BROKER);
                    ended = over.await(FLAP_FROZEN.toMillis(), TimeUnit.MILLISECONDS);
                    cluster.restoreBroker(SECOND_FAULTY_BROKER);
                    ended = ended || over.await(FLAP_ANSWERING.toMillis(), TimeUnit.MILLISECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /** Lets {@code length} pass, in windows of equal length: a short last one would report a rate of its own. */
        private void hold(Phase phase, Duration length) throws InterruptedException {
            long count = Math.max(1, Math.round((double) length.toNanos() / cell.window().toNanos()));
            long start = System.nanoTime();
            for (long i = 1; i <= count; i++) {
                TimeUnit.NANOSECONDS.sleep(start + length.toNanos() * i / count - System.nanoTime());
                sample(phase);
            }
        }

        /**
         * Waits until nothing is left to deliver, at most {@link #DRAIN_BOUND}. Running out is not thrown: a quarantined
         * row holds back its aggregate for good, and the verification that follows says which events are missing.
         */
        private boolean drain(long thawedAtNanos) throws InterruptedException {
            long nextSample = System.nanoTime() + cell.window().toNanos();
            while (env.lagProbe().inProgressForNamespace(namespaceOf(cell)).pending() > 0) {
                if (System.nanoTime() - thawedAtNanos > DRAIN_BOUND.toNanos()) {
                    return false;
                }
                if (System.nanoTime() >= nextSample) {
                    sample(Phase.DRAIN);
                    nextSample += cell.window().toNanos();
                }
                Thread.sleep(DRAIN_POLL.toMillis());
            }
            return true;
        }

        private void startSampling() {
            sampledAtNanos = System.nanoTime();
            jvmCpuNanos = jvmCpuNanos();
            postgres = env.postgresUsage();
            relay.next(1);   // what the relay counted before this cell is not of its first window
        }

        private void sample(Phase phase) {
            long now = System.nanoTime();
            double seconds = Math.max(1, now - sampledAtNanos) / 1e9;
            sampledAtNanos = now;
            Map<String, GroupSample> samples = new LinkedHashMap<>();
            groups.forEach(group -> samples.put(group.name, group.sample(seconds)));
            long written = groups.stream().mapToLong(Group::writtenSinceLastSample).sum();

            long cpu = jvmCpuNanos();
            double jvmCores = (cpu - jvmCpuNanos) / 1e9 / seconds;
            jvmCpuNanos = cpu;
            Optional<ContainerUsage> usage = env.postgresUsage();
            double postgresCores = usage.isPresent() && postgres.isPresent()
                    ? (usage.get().cpuMicros() - postgres.get().cpuMicros()) / 1e6 / seconds : -1;
            postgres = usage;

            Window window = new Window(phase, samples, written / seconds,
                    env.lagProbe().backlogForNamespace(namespaceOf(cell)), postgresCores,
                    usage.map(used -> megabytes(used.memoryBytes())).orElse(-1L), env.lagProbe().maintenance(),
                    jvmCores, heapMegabytes(), relay.next(seconds));
            windows.add(window);
            print(window);
        }

        private void print(Window w) {
            StringBuilder line = new StringBuilder(String.format(Locale.ROOT, "S13 %s @%s %-6s", cell.name(),
                    LocalTime.now().truncatedTo(ChronoUnit.SECONDS), w.phase()));
            w.groups().forEach((name, sample) -> line.append(String.format(Locale.ROOT,
                    " | %s %.1f/s p50=%dms max=%dms", name, sample.deliveredPerSecond(),
                    sample.delay().p50().toMillis(), sample.delay().max().toMillis())));
            line.append(String.format(Locale.ROOT, " | written %.1f/s waiting=%d putOff=%d | pg %.2f cores %dMB "
                            + "dead=%d autovacuums=%d checkpoints=%d | jvm %.2f cores heap=%dMB "
                            + "| relay says published=%.1f/s p95=%.1fs oldest=%.0fs cycle=%.1fs stopped=%d",
                    w.writtenPerSecond(), w.backlog().waiting(), w.backlog().putOff(), w.postgresCores(),
                    w.postgresMegabytes(), w.maintenance().deadTuples(), w.maintenance().autovacuums(),
                    w.maintenance().checkpoints(), w.jvmCores(), w.heapMegabytes(),
                    w.relay().publishedPerSecond(), w.relay().latencySeconds(), w.relay().oldestSeconds(),
                    w.relay().cycleAgeSeconds(), w.relay().stoppedDestinations()));
            System.out.println(line);
        }

        private CellResult result(boolean drained, long drainMillis) throws InterruptedException {
            long missing = 0;
            long violations = 0;
            long duplicates = 0;
            for (Group group : groups) {
                ScenarioSupport.CorrectnessReport report = ScenarioSupport.verify(group.generator, group.consumer);
                missing += report.missingKeys().size();
                violations += report.orderingViolations();
                duplicates += report.duplicateCount();
            }
            // After the verification, which waits for the consumers: the last events are often the longest delays.
            sample(Phase.DRAIN);
            return new CellResult(cell, List.copyOf(windows), drained, drainMillis, missing, violations, duplicates,
                    env.lagProbe().failedForNamespace(namespaceOf(cell)));
        }
    }

    private record CellResult(Cell cell, List<Window> windows, boolean drained, long drainMillis, long missing,
                              long violations, long duplicates, long quarantined) {

        /** Correctness only, as in every scenario: a fault that had no effect is said, not failed. */
        boolean passed() {
            return missing == 0 && violations == 0;
        }

        boolean faultObserved() {
            return windows.stream().anyMatch(w -> w.phase() == Phase.OUTAGE && w.backlog().putOff() > 0);
        }

        private double lowestHealthyRate() {
            return outageWindows().stream().mapToDouble(w -> w.groups().get("healthy").deliveredPerSecond())
                    .min().orElse(0);
        }

        private long longestHealthyDelayMillis() {
            return outageWindows().stream().mapToLong(w -> w.groups().get("healthy").delay().max().toMillis())
                    .max().orElse(0);
        }

        private long longestFlappingDelayMillis() {
            return windows.stream()
                    .filter(w -> w.phase() != Phase.BEFORE && w.groups().containsKey("flapping"))
                    .mapToLong(w -> w.groups().get("flapping").delay().max().toMillis()).max().orElse(0);
        }

        private long peakBacklog() {
            return windows.stream().mapToLong(w -> w.backlog().waiting()).max().orElse(0);
        }

        private double postgresCores() {
            return outageWindows().stream().mapToDouble(Window::postgresCores).average().orElse(-1);
        }

        private double jvmCores() {
            return outageWindows().stream().mapToDouble(Window::jvmCores).average().orElse(-1);
        }

        private long peakPostgresMegabytes() {
            return windows.stream().mapToLong(Window::postgresMegabytes).max().orElse(-1);
        }

        private long peakHeapMegabytes() {
            return windows.stream().mapToLong(Window::heapMegabytes).max().orElse(0);
        }

        private int mostStoppedDestinations() {
            return outageWindows().stream().mapToInt(w -> w.relay().stoppedDestinations()).max().orElse(0);
        }

        private List<Window> outageWindows() {
            return windows.stream().filter(w -> w.phase() == Phase.OUTAGE).toList();
        }

        String summary() {
            return String.format(Locale.ROOT, "%s: %s%ds outage; healthy partition at least %.1f/s, longest delay %dms; "
                            + "%speak backlog %d, %s in %.1fs; pg %.2f cores, peak %dMB; jvm %.2f cores, peak heap %dMB; "
                            + "%d missing, %d ordering violations, %d duplicates, %d rows quarantined",
                    cell.name(), faultObserved() ? "" : "FAULT NOT OBSERVED, ", cell.outage().toSeconds(),
                    lowestHealthyRate(), longestHealthyDelayMillis(),
                    cell.flapping() ? "flapping partitions' longest delay " + longestFlappingDelayMillis() + "ms; " : "",
                    peakBacklog(), drained ? "drained" : "NOT DRAINED", drainMillis / 1000.0, postgresCores(),
                    peakPostgresMegabytes(), jvmCores(), peakHeapMegabytes(), missing, violations, duplicates,
                    quarantined);
        }

        void addTo(Map<String, Object> metrics) {
            String prefix = cell.name() + '.';
            metrics.put(prefix + FAULT_OBSERVED, faultObserved());
            metrics.put(prefix + STOPPED_DESTINATIONS, mostStoppedDestinations());
            metrics.put(prefix + "outageSeconds", cell.outage().toSeconds());
            metrics.put(prefix + "lowestHealthyRatePerSecond", lowestHealthyRate());
            metrics.put(prefix + "longestHealthyDelayMillis", longestHealthyDelayMillis());
            if (cell.flapping()) {
                metrics.put(prefix + "longestFlappingDelayMillis", longestFlappingDelayMillis());
            }
            metrics.put(prefix + "peakBacklog", peakBacklog());
            metrics.put(prefix + "drained", drained);
            metrics.put(prefix + "drainMillis", drainMillis);
            metrics.put(prefix + "postgresCores", postgresCores());
            metrics.put(prefix + "peakPostgresMegabytes", peakPostgresMegabytes());
            metrics.put(prefix + "jvmCores", jvmCores());
            metrics.put(prefix + "peakHeapMegabytes", peakHeapMegabytes());
            metrics.put(prefix + "missingKeys", missing);
            metrics.put(prefix + "orderingViolations", violations);
            metrics.put(prefix + "duplicates", duplicates);
            metrics.put(prefix + "quarantinedRows", quarantined);
        }
    }

    /** Suffix of the metric saying, for each cell, whether the relay ever put a row off. */
    public static final String FAULT_OBSERVED = "faultObserved";

    /** Suffix of the metric with the most destinations the relay's own gauge reported as stopped, for each cell. */
    public static final String STOPPED_DESTINATIONS = "mostStoppedDestinations";

    private static double totalRate(BenchmarkConfig cfg) {
        return cfg.offeredRate() > 0 ? cfg.offeredRate() : NOMINAL_RATE_PER_SECOND;
    }

    private static String namespaceOf(Cell cell) {
        return "S13-" + cell.name();
    }

    private static long jvmCpuNanos() {
        return ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class).getProcessCpuTime();
    }

    private static long heapMegabytes() {
        Runtime runtime = Runtime.getRuntime();
        return megabytes(runtime.totalMemory() - runtime.freeMemory());
    }

    private static long megabytes(long bytes) {
        return bytes / (1024 * 1024);
    }
}
