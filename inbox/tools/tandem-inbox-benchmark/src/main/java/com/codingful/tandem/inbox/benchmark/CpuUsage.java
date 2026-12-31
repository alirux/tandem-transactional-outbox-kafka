package com.codingful.tandem.inbox.benchmark;

import java.lang.management.ManagementFactory;
import java.util.List;

/**
 * The CPU of a run (docs/LLD-benchmark.md §3): the harness JVM, the container of the database and the Kafka
 * container, read as cumulative nanoseconds of CPU time, so that two readings give the CPU of what happened
 * between them. The arithmetic is pure and tested; the readers are the two small methods at the end.
 */
public final class CpuUsage {

    private CpuUsage() {
    }

    /**
     * One reading of the three counters.
     *
     * @param wallNanos     {@link System#nanoTime()} at the reading
     * @param harnessNanos  CPU time of the harness JVM
     * @param databaseNanos CPU time of the container of the database
     * @param kafkaNanos    CPU time of the Kafka container
     * @param events        the records handled so far by what is measured
     */
    public record Snapshot(long wallNanos, long harnessNanos, long databaseNanos, long kafkaNanos, long events) {
    }

    /**
     * The part of a reading that is taken at an instant: the containers' counters are resolved later, by
     * interpolation ({@link ContainerCpu}).
     *
     * @param wallNanos    {@link System#nanoTime()} at the reading
     * @param harnessNanos CPU time of the harness JVM
     * @param events       the records handled so far
     */
    public record Mark(long wallNanos, long harnessNanos, long events) {
    }

    /**
     * What happened between two readings.
     *
     * @param seconds         the wall time
     * @param harnessSeconds  the CPU seconds of the harness
     * @param databaseSeconds the CPU seconds of the database
     * @param kafkaSeconds    the CPU seconds of Kafka
     * @param events          the records handled between the readings
     */
    public record Window(double seconds, double harnessSeconds, double databaseSeconds, double kafkaSeconds,
                         long events) {

        /** @return the CPU seconds of the three components */
        public double totalSeconds() {
            return harnessSeconds + databaseSeconds + kafkaSeconds;
        }

        /**
         * @param variant  the variant of the rows
         * @param database the database, which names its rows
         * @return the CPU in core seconds, and in milliseconds of CPU per thousand events, per component and in total
         */
        public List<Row> rows(String variant, Database database) {
            return List.of(
                    Row.of(variant, "cpu.window", seconds, "s"),
                    Row.of(variant, "cpu.events", events, "events"),
                    Row.of(variant, "cpu.harness", harnessSeconds, "core-s"),
                    Row.of(variant, "cpu." + database.label(), databaseSeconds, "core-s"),
                    Row.of(variant, "cpu.kafka", kafkaSeconds, "core-s"),
                    Row.of(variant, "cpu.harness.per_1k", perThousand(harnessSeconds, events), "ms/1k events"),
                    Row.of(variant, "cpu." + database.label() + ".per_1k", perThousand(databaseSeconds, events), "ms/1k events"),
                    Row.of(variant, "cpu.kafka.per_1k", perThousand(kafkaSeconds, events), "ms/1k events"),
                    Row.of(variant, "cpu.total.per_1k", perThousand(totalSeconds(), events), "ms/1k events"));
        }
    }

    /**
     * @param from the first reading
     * @param to   the second reading
     * @return the difference, never negative (a counter that went backwards counts as zero)
     */
    public static Window between(Snapshot from, Snapshot to) {
        return new Window(
                Math.max(0, to.wallNanos() - from.wallNanos()) / 1e9,
                Math.max(0, to.harnessNanos() - from.harnessNanos()) / 1e9,
                Math.max(0, to.databaseNanos() - from.databaseNanos()) / 1e9,
                Math.max(0, to.kafkaNanos() - from.kafkaNanos()) / 1e9,
                Math.max(0, to.events() - from.events()));
    }

    /**
     * @param t0 the instant of the first sample
     * @param v0 the counter at {@code t0}
     * @param t1 the instant of the second sample
     * @param v1 the counter at {@code t1}
     * @param t  the instant wanted
     * @return the counter at {@code t}, interpolated between the samples and held at the nearer one outside them
     */
    public static long interpolate(long t0, long v0, long t1, long v1, long t) {
        if (t <= t0 || t1 <= t0) {
            return v0;
        }
        if (t >= t1) {
            return v1;
        }
        return v0 + (long) ((double) (v1 - v0) * (t - t0) / (t1 - t0));
    }

    /**
     * @param cpuSeconds CPU seconds
     * @param events     events handled in them
     * @return milliseconds of CPU per thousand events, 0 when there were none
     */
    public static double perThousand(double cpuSeconds, long events) {
        return events <= 0 ? 0 : cpuSeconds * 1000.0 / (events / 1000.0);
    }

    /**
     * @param cpuNanosBefore a cumulative CPU counter
     * @param cpuNanosAfter  the same counter later
     * @param wallNanos      the wall time between the two
     * @return the cores used on average between them
     */
    public static double cores(long cpuNanosBefore, long cpuNanosAfter, long wallNanos) {
        return wallNanos <= 0 ? 0 : Math.max(0, cpuNanosAfter - cpuNanosBefore) / (double) wallNanos;
    }

    /** @return CPU time of this JVM in nanoseconds, or 0 when the platform does not say */
    public static long processCpuNanos() {
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            return Math.max(0, os.getProcessCpuTime());
        }
        return 0;
    }
}
