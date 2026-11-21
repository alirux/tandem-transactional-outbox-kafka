package com.codingful.tandem.inbox.benchmark;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * The producers of the paced end to end scenarios, an open model (docs/LLD-benchmark.md §4.1): the
 * {@code n}th event is due at {@code start + n / rate} whatever happened to the ones before, a pool of
 * threads takes the indices in turn, and a late write keeps its intended time, so its delay is in the latency.
 */
public final class PacedWriters {

    /** One write of the event {@code n}, returning the amount it carried. */
    @FunctionalInterface
    public interface Write {
        /**
         * @param n        the index of the event
         * @param intended the intended time of the event, in {@link System#nanoTime()} units
         * @return the amount of the event, which the ledger will hold once it is applied
         * @throws Exception when the write fails
         */
        long write(long n, long intended) throws Exception;
    }

    /**
     * What the writers did.
     *
     * @param written the events committed
     * @param failed  the writes that failed
     * @param amount  the sum of the amounts of the events committed
     */
    public record Result(long written, long failed, long amount) {
    }

    private final int threads;
    private final int rate;
    private final long total;
    private final Write write;
    private final AtomicLong next = new AtomicLong();
    private final LongAdder written = new LongAdder();
    private final LongAdder failed = new LongAdder();
    private final LongAdder amount = new LongAdder();
    private final List<Thread> workers = new ArrayList<>();
    private volatile long startNanos;

    /**
     * @param threads the writer threads
     * @param rate    events per second
     * @param total   the events of the run
     * @param write   one write
     */
    public PacedWriters(int threads, int rate, long total, Write write) {
        this.threads = threads;
        this.rate = rate;
        this.total = total;
        this.write = write;
    }

    /** Starts the writers; the first event is due now. */
    public void start() {
        startNanos = System.nanoTime();
        Pacer pacer = new Pacer(startNanos, rate);
        for (int i = 0; i < threads; i++) {
            Thread thread = new Thread(() -> {
                long n;
                while ((n = next.getAndIncrement()) < total) {
                    long intended = pacer.awaitIntended(n);
                    try {
                        amount.add(write.write(n, intended));
                        written.increment();
                    } catch (Exception e) {
                        failed.increment();
                        System.err.println("write " + n + " failed: " + e);
                    }
                }
            }, "bench-writer-" + i);
            thread.setDaemon(true);
            workers.add(thread);
            thread.start();
        }
    }

    /** @return the {@link System#nanoTime()} of the start */
    public long startNanos() {
        return startNanos;
    }

    /** @return whether every event has been handed out and written */
    public boolean finished() {
        return workers.stream().noneMatch(Thread::isAlive);
    }

    /**
     * Waits for every write to end.
     *
     * @return what the writers did
     * @throws InterruptedException when interrupted
     */
    public Result await() throws InterruptedException {
        for (Thread thread : workers) {
            thread.join();
        }
        return new Result(written.sum(), failed.sum(), amount.sum());
    }
}
