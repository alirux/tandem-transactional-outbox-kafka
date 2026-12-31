package com.codingful.tandem.inbox.benchmark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.function.LongSupplier;

/**
 * The time series of a run (docs/LLD-benchmark.md §3): every second, the cores used by the harness, by
 * the database and by Kafka, the records the running variant has handled and the memory of each, written to
 * {@code timeseries.csv}. The scenarios say what is running with {@link #scenario} and {@link #variant}; it
 * is a label and a counter, nothing is measured by it, so the charts can shade the scenarios.
 */
public final class Timeline implements AutoCloseable {

    private static final double MIB = 1024.0 * 1024.0;

    private static final long PERIOD_MS = 1000;

    /**
     * @param database the database, which names its columns
     * @return the header line
     */
    public static String header(Database database) {
        String db = database.label();
        return "elapsed_s,scenario,variant,harness_cpu_cores," + db + "_cpu_cores,kafka_cpu_cores,records_done,"
                + "harness_heap_mib," + db + "_memory_mib,kafka_memory_mib";
    }

    private volatile String scenario = "-";
    private volatile String variant = "-";
    private volatile LongSupplier records = () -> 0;
    private volatile Thread thread;

    /** @param id the scenario that is running, or {@code -} */
    public void scenario(String id) {
        this.scenario = id;
        this.variant = "-";
        this.records = () -> 0;
    }

    /**
     * @param name    the variant that is running, or {@code -}
     * @param counter the records it has handled so far
     */
    public void variant(String name, LongSupplier counter) {
        this.records = counter;
        this.variant = name;
    }

    /** The variant is over (the topic is being filled, a table is being sized). */
    public void idle() {
        this.variant = "-";
        this.records = () -> 0;
    }

    /**
     * @param elapsedSeconds seconds since the start
     * @param scenario       the scenario label
     * @param variant        the variant label
     * @param harness        cores used by the harness since the last line
     * @param database       cores used by the database
     * @param kafka          cores used by Kafka
     * @param records        the records handled
     * @param heap           bytes used in the heap of the harness
     * @param databaseMemory bytes used by the container of the database
     * @param kafkaMemory    bytes used by the container of Kafka
     * @return the line of the CSV
     */
    public static String line(double elapsedSeconds, String scenario, String variant, double harness, double database,
                              double kafka, long records, long heap, long databaseMemory, long kafkaMemory) {
        return String.format(Locale.ROOT, "%.1f,%s,%s,%.3f,%.3f,%.3f,%d,%.0f,%.0f,%.0f", elapsedSeconds,
                ResultsWriter.field(scenario), ResultsWriter.field(variant), harness, database, kafka, records,
                heap / MIB, databaseMemory / MIB, kafkaMemory / MIB);
    }

    /**
     * Starts the sampler, one line per second until {@link #close()}.
     *
     * @param environment the containers to read
     * @param directory   where {@code timeseries.csv} goes
     */
    public void start(BenchmarkEnvironment environment, Path directory) {
        Path file = directory.resolve("timeseries.csv");
        try {
            Files.createDirectories(directory);
            Files.writeString(file, header(environment.database()) + "\n", StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Thread sampler = new Thread(() -> sample(environment, file), "bench-timeline");
        sampler.setDaemon(true);
        thread = sampler;
        sampler.start();
    }

    private void sample(BenchmarkEnvironment environment, Path file) {
        long begin = System.nanoTime();
        CpuUsage.Mark last = environment.mark(0);
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Thread.sleep(PERIOD_MS);
                long done = records.getAsLong();
                CpuUsage.Mark now = environment.mark(done);
                String text = line((now.wallNanos() - begin) / 1e9, scenario, variant,
                        CpuUsage.cores(last.harnessNanos(), now.harnessNanos(), now.wallNanos() - last.wallNanos()),
                        environment.databaseCores(), environment.kafkaCores(), done,
                        Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory(),
                        environment.databaseMemory(), environment.kafkaMemory()) + "\n";
                Files.writeString(file, text, StandardCharsets.UTF_8, StandardOpenOption.APPEND);
                last = now;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            System.err.println("timeline stopped: " + e);
        }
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
    }
}
