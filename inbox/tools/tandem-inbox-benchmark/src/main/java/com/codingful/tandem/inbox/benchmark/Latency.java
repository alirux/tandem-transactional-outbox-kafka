package com.codingful.tandem.inbox.benchmark;

import java.util.List;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * An HdrHistogram of durations in nanoseconds: 3 significant digits, ceiling 10 seconds
 * (docs/LLD-benchmark.md §4.1). Safe for many writer threads.
 */
public final class Latency {

    private static final long CEILING_NANOS = 10_000_000_000L;

    private final Recorder recorder = new Recorder(CEILING_NANOS, 3);
    private Histogram total;

    /** @param nanos a duration; clamped to the ceiling, at least 1 */
    public void record(long nanos) {
        recorder.recordValue(Math.max(1, Math.min(nanos, CEILING_NANOS)));
    }

    /** Throws away what was recorded so far (the warm up). */
    public synchronized void discard() {
        recorder.getIntervalHistogram();
        total = null;
    }

    /** @return everything recorded since the last {@link #discard()} */
    public synchronized Histogram histogram() {
        Histogram interval = recorder.getIntervalHistogram();
        if (total == null) {
            total = interval;
        } else {
            total.add(interval);
        }
        return total;
    }

    /** @return how many durations were recorded since the last {@link #discard()} */
    public long count() {
        return histogram().getTotalCount();
    }

    /**
     * @param variant the variant of the rows
     * @param metric  the prefix of the metric names, such as {@code service_time}
     * @return the rows: count, p50, p99, p99.9 and max, in milliseconds
     */
    public List<Row> rows(String variant, String metric) {
        Histogram h = histogram();
        return List.of(
                Row.of(variant, metric + ".count", h.getTotalCount(), "events"),
                Row.of(variant, metric + ".p50", ms(h.getValueAtPercentile(50)), "ms"),
                Row.of(variant, metric + ".p99", ms(h.getValueAtPercentile(99)), "ms"),
                Row.of(variant, metric + ".p99.9", ms(h.getValueAtPercentile(99.9)), "ms"),
                Row.of(variant, metric + ".max", ms(h.getMaxValue()), "ms"));
    }

    /** @return the median in milliseconds */
    public double p50Ms() {
        return ms(histogram().getValueAtPercentile(50));
    }

    /** @return the 99th percentile in milliseconds */
    public double p99Ms() {
        return ms(histogram().getValueAtPercentile(99));
    }

    private static double ms(long nanos) {
        return nanos / 1_000_000.0;
    }
}
