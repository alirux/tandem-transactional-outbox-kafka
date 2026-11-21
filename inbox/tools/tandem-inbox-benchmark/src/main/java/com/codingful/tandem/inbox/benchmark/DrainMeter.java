package com.codingful.tandem.inbox.benchmark;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

/**
 * The stopwatch of a drain (docs/LLD-benchmark.md §4.1): the service time of every record, from the start
 * of its transaction to its commit, in an HdrHistogram, and the throughput over the measured window.
 *
 * <p>A drain has no arrival schedule, so there is no coordinated omission to correct: it measures the
 * cost. The warm up is the first {@code warmup} seconds, or the first half of the records when the drain
 * is shorter than that: a short drain still measures something. What happens before is discarded.
 */
public final class DrainMeter {

    private static final long NONE = Long.MIN_VALUE;

    /**
     * The figures of a drain.
     *
     * @param processed  the records handled, warm up included
     * @param measured   the records of the measured window
     * @param seconds    the length of the measured window
     * @param throughput the records per second of the measured window
     * @param failures   the records whose transaction failed
     */
    public record Result(long processed, long measured, double seconds, double throughput, long failures) {
    }

    private final long expected;
    private final long warmupNanos;
    private final AtomicLong created = new AtomicLong(NONE);
    private final AtomicLong began = new AtomicLong();
    private final AtomicLong done = new AtomicLong();
    private final AtomicLong measureStart = new AtomicLong(NONE);
    private final LongAdder measured = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAccumulator lastEnd = new LongAccumulator(Math::max, NONE);
    private final Latency latency = new Latency();
    private final CountDownLatch finished = new CountDownLatch(1);
    private final CountDownLatch measuring = new CountDownLatch(1);

    /**
     * @param expected the records the drain must handle
     * @param warmup   the seconds of warm up
     */
    public DrainMeter(long expected, int warmup) {
        this.expected = expected;
        this.warmupNanos = Duration.ofSeconds(warmup).toNanos();
    }

    /** @return the start of a record's transaction, to give to {@link #end} */
    public long begin() {
        long now = System.nanoTime();
        // The warm up runs from the first record, not from the creation: a Spring context takes seconds to start.
        created.compareAndSet(NONE, now);
        if (measureStart.get() == NONE && (now - created.get() >= warmupNanos || began.get() >= expected / 2)) {
            if (measureStart.compareAndSet(NONE, now)) {
                measuring.countDown();
            }
        }
        began.incrementAndGet();
        return now;
    }

    /**
     * The record committed.
     *
     * @param start the value {@link #begin} returned
     */
    public void end(long start) {
        long end = System.nanoTime();
        long from = measureStart.get();
        if (from != NONE && start >= from) {
            latency.record(end - start);
            measured.increment();
            lastEnd.accumulate(end);
        }
        if (done.incrementAndGet() >= expected) {
            finished.countDown();
        }
    }

    /** The record's transaction failed: it counts as handled, not as measured. */
    public void fail() {
        failures.increment();
        if (done.incrementAndGet() >= expected) {
            finished.countDown();
        }
    }

    /** @return the records handled so far */
    public long processed() {
        return done.get();
    }

    /**
     * @param timeout the bound
     * @return whether every record was handled in time
     * @throws InterruptedException when interrupted
     */
    public boolean await(Duration timeout) throws InterruptedException {
        return finished.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * @param timeout the bound
     * @return whether the measured window has started (the warm up is over)
     * @throws InterruptedException when interrupted
     */
    public boolean awaitMeasuring(Duration timeout) throws InterruptedException {
        return measuring.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /** @return the service times of the measured window */
    public Latency latency() {
        return latency;
    }

    /** @return the figures so far */
    public Result result() {
        long from = measureStart.get();
        long count = measured.sum();
        double seconds = from == NONE || count == 0 ? 0 : (lastEnd.get() - from) / 1e9;
        double throughput = seconds > 0 ? count / seconds : 0;
        return new Result(done.get(), count, seconds, throughput, failures.sum());
    }

    /**
     * @param variant the variant of the rows
     * @return throughput, the window and the service time, as rows of the results
     */
    public java.util.List<Row> rows(String variant) {
        Result result = result();
        java.util.List<Row> rows = new java.util.ArrayList<>();
        rows.add(Row.of(variant, "throughput", result.throughput(), "records/s"));
        rows.add(Row.of(variant, "records.measured", result.measured(), "records"));
        rows.add(Row.of(variant, "window", result.seconds(), "s"));
        rows.addAll(latency.rows(variant, "service_time"));
        return rows;
    }
}
