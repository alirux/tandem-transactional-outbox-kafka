package com.codingful.tandem.inbox.benchmark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * The diagnosis of the end to end tail (docs/LLD-benchmark.md §3): one line per second in
 * {@code e1-probe.csv}, so that a slow second can be put next to what PostgreSQL and the JVM were doing in
 * it. Per second: the latency of the events applied in it (end to end, from the relay's publish, and the
 * difference, the producer's share), the outbox (pending rows, the age of the oldest, dead tuples,
 * autovacuums), the dead tuples of the consumer's tables, checkpoints, WAL, the GC pauses of the harness,
 * and what the active backends of PostgreSQL waited on, sampled five times a second. At the end the log of
 * PostgreSQL, with every autovacuum and checkpoint, goes to {@code postgres.log}.
 *
 * <p>It reads statistics only, on two connections of its own, about ten small queries a second: little
 * next to the load, but not nothing, so the published figures come from runs without it.
 */
public final class E1Probe implements ConsumerGroup.Tap, AutoCloseable {

    /** The header line of {@code e1-probe.csv}. */
    public static final String HEADER = "elapsed_s,wall_ms,applied,e2e_p50_ms,e2e_p99_ms,e2e_max_ms,"
            + "pub_p50_ms,pub_p99_ms,pub_max_ms,producer_p99_ms,producer_max_ms,outbox_pending,outbox_oldest_ms,"
            + "outbox_live,outbox_dead,outbox_autovacuums,billing_dead,billing_autovacuums,checkpoints,"
            + "checkpoint_write_ms,checkpoint_sync_ms,wal_kb,wal_syncs,wal_sync_ms,gc_ms,deliver_p99_ms,deliver_max_ms,"
            + "in_batch_p99_ms,service_p99_ms,service_max_ms,commit_max_ms,commits,waits";

    private static final long CEILING_NANOS = 60_000_000_000L;
    private static final int SAMPLES_PER_SECOND = 5;

    private final Recorder endToEnd = new Recorder(CEILING_NANOS, 2);
    private final Recorder fromPublish = new Recorder(CEILING_NANOS, 2);
    private final Recorder producer = new Recorder(CEILING_NANOS, 2);
    private final Recorder deliver = new Recorder(CEILING_NANOS, 2);
    private final Recorder inBatch = new Recorder(CEILING_NANOS, 2);
    private final Recorder service = new Recorder(CEILING_NANOS, 2);
    private final Recorder commit = new Recorder(CEILING_NANOS, 2);
    private final BenchmarkEnvironment environment;
    private final Path directory;
    private final LongSupplier applied;
    private Thread thread;

    /**
     * @param environment the containers
     * @param directory   where the files go
     * @param applied     the events applied so far
     */
    public E1Probe(BenchmarkEnvironment environment, Path directory, LongSupplier applied) {
        this.environment = environment;
        this.directory = directory;
        this.applied = applied;
    }

    @Override
    public void applied(long endToEndNanos, long fromPublishNanos, long inBatchNanos, long serviceNanos) {
        long published = clamp(fromPublishNanos);
        fromPublish.recordValue(published);
        deliver.recordValue(clamp(fromPublishNanos - inBatchNanos - serviceNanos));
        inBatch.recordValue(clamp(inBatchNanos));
        service.recordValue(clamp(serviceNanos));
        if (endToEndNanos >= 0) {
            endToEnd.recordValue(clamp(endToEndNanos));
            producer.recordValue(clamp(endToEndNanos - fromPublishNanos));
        }
    }

    @Override
    public void committed(long nanos) {
        commit.recordValue(clamp(nanos));
    }

    /** Turns on the logs and the timings it reads, then starts sampling. */
    public void start() {
        Path file = directory.resolve("e1-probe.csv");
        try {
            Files.createDirectories(directory);
            Files.writeString(file, HEADER + "\n", StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try (Connection admin = connect("billing"); Statement statement = admin.createStatement()) {
            statement.execute("ALTER SYSTEM SET log_autovacuum_min_duration = 0");
            statement.execute("ALTER SYSTEM SET log_checkpoints = on");
            statement.execute("ALTER SYSTEM SET track_wal_io_timing = on");
            statement.execute("SELECT pg_reload_conf()");
        } catch (SQLException e) {
            System.err.println("probe: could not turn on the logs: " + e);
        }
        Thread sampler = new Thread(() -> sample(file), "bench-e1-probe");
        sampler.setDaemon(true);
        thread = sampler;
        sampler.start();
    }

    private void sample(Path file) {
        long begin = System.nanoTime();
        try (Connection orders = connect("orders"); Connection billing = connect("billing")) {
            long gcBefore = gcMillis();
            while (!Thread.currentThread().isInterrupted()) {
                Map<String, Integer> waits = new TreeMap<>();
                for (int i = 0; i < SAMPLES_PER_SECOND; i++) {
                    Thread.sleep(1000 / SAMPLES_PER_SECOND);
                    waits(billing, waits);
                }
                long gcNow = gcMillis();
                String line = line((System.nanoTime() - begin) / 1e9, orders, billing, gcNow - gcBefore, waits);
                gcBefore = gcNow;
                Files.writeString(file, line + "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | SQLException | RuntimeException e) {
            System.err.println("probe stopped: " + e);
        }
    }

    private String line(double elapsed, Connection orders, Connection billing, long gcMillis,
                        Map<String, Integer> waits) throws SQLException {
        Histogram e2e = endToEnd.getIntervalHistogram();
        Histogram pub = fromPublish.getIntervalHistogram();
        Histogram prod = producer.getIntervalHistogram();
        Histogram del = deliver.getIntervalHistogram();
        Histogram batch = inBatch.getIntervalHistogram();
        Histogram svc = service.getIntervalHistogram();
        Histogram com = commit.getIntervalHistogram();
        String outbox = row(orders, """
                SELECT (SELECT count(*) FROM tandem_outbox WHERE status = 0),
                       (SELECT coalesce(extract(epoch FROM now() - min(created_at)) * 1000, 0)::bigint
                          FROM tandem_outbox WHERE status = 0),
                       n_live_tup, n_dead_tup, autovacuum_count
                  FROM pg_stat_user_tables WHERE relname = 'tandem_outbox'""", 5);
        String consumer = row(billing, """
                SELECT coalesce(sum(n_dead_tup), 0), coalesce(sum(autovacuum_count), 0)
                  FROM pg_stat_user_tables""", 2);
        String checkpoints = row(billing, """
                SELECT checkpoints_timed + checkpoints_req, checkpoint_write_time::bigint,
                       checkpoint_sync_time::bigint FROM pg_stat_bgwriter""", 3);
        String wal = row(billing, "SELECT (wal_bytes / 1024)::bigint, wal_sync, wal_sync_time::bigint FROM pg_stat_wal", 3);
        StringBuilder summary = new StringBuilder();
        waits.forEach((event, count) -> summary.append(summary.isEmpty() ? "" : " ").append(event).append('=')
                .append(count));
        return String.join(",", String.format(Locale.ROOT, "%.1f", elapsed),
                Long.toString(System.currentTimeMillis()), Long.toString(applied.getAsLong()),
                ms(e2e, 50), ms(e2e, 99), max(e2e), ms(pub, 50), ms(pub, 99), max(pub), ms(prod, 99), max(prod),
                outbox, consumer, checkpoints, wal, Long.toString(gcMillis), ms(del, 99), max(del), ms(batch, 99),
                ms(svc, 99), max(svc), max(com), Long.toString(com.getTotalCount()),
                ResultsWriter.field(summary.toString()));
    }

    private static void waits(Connection connection, Map<String, Integer> waits) {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery("""
                SELECT CASE WHEN backend_type = 'client backend' THEN datname ELSE backend_type END,
                       coalesce(wait_event_type || '.' || wait_event, 'CPU')
                  FROM pg_stat_activity
                 WHERE state IS DISTINCT FROM 'idle' AND pid <> pg_backend_pid()
                   AND backend_type IN ('client backend', 'autovacuum worker', 'checkpointer', 'walwriter')
                   AND (backend_type <> 'client backend' OR state = 'active')
                   AND (backend_type IN ('client backend', 'autovacuum worker') OR wait_event_type IS NULL
                        OR wait_event_type = 'IO')""")) {
            while (rows.next()) {
                waits.merge(rows.getString(1) + ":" + rows.getString(2), 1, Integer::sum);
            }
        } catch (SQLException e) {
            waits.merge("probe-error", 1, Integer::sum);
        }
    }

    private static String row(Connection connection, String sql, int columns) {
        try (Statement statement = connection.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
            StringBuilder line = new StringBuilder();
            boolean found = rows.next();
            for (int i = 1; i <= columns; i++) {
                line.append(i > 1 ? "," : "").append(found ? rows.getString(i) : "");
            }
            return line.toString();
        } catch (SQLException e) {
            return ",".repeat(columns - 1);
        }
    }

    private Connection connect(String database) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + environment.postgresHost() + ":"
                + environment.postgresPort() + "/" + database, environment.postgresUser(),
                environment.postgresPassword());
    }

    private static long gcMillis() {
        long total = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            total += Math.max(0, bean.getCollectionTime());
        }
        return total;
    }

    private static long clamp(long nanos) {
        return Math.max(1, Math.min(nanos, CEILING_NANOS));
    }

    private static String ms(Histogram histogram, double percentile) {
        return histogram.getTotalCount() == 0 ? ""
                : String.format(Locale.ROOT, "%.1f", histogram.getValueAtPercentile(percentile) / 1e6);
    }

    private static String max(Histogram histogram) {
        return histogram.getTotalCount() == 0 ? ""
                : String.format(Locale.ROOT, "%.1f", histogram.getMaxValue() / 1e6);
    }

    @Override
    public void close() {
        Thread sampler = thread;
        if (sampler != null) {
            sampler.interrupt();
            try {
                sampler.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            Files.writeString(directory.resolve("postgres.log"), environment.postgresLogs(), StandardCharsets.UTF_8);
        } catch (IOException | RuntimeException e) {
            System.err.println("probe: could not write the log of PostgreSQL: " + e);
        }
    }
}
