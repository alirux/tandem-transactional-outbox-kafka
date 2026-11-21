package com.codingful.tandem.inbox.benchmark;

import java.util.concurrent.locks.LockSupport;

/**
 * The schedule of an open model (docs/LLD-benchmark.md §4.1): the {@code n}th event is due at
 * {@code start + n / rate}, whatever happened to the ones before. A late send does not move the
 * schedule, so its delay shows in the latency measured from the intended time: no coordinated omission.
 */
public final class Pacer {

    private final long startNanos;
    private final int rate;

    /**
     * @param startNanos the {@link System#nanoTime()} of the first event
     * @param rate       events per second
     */
    public Pacer(long startNanos, int rate) {
        if (rate < 1) {
            throw new IllegalArgumentException("rate must be at least 1: " + rate);
        }
        this.startNanos = startNanos;
        this.rate = rate;
    }

    /**
     * @param n the index of the event, from 0
     * @return the intended time of the event, in {@link System#nanoTime()} units
     */
    public long intendedNanos(long n) {
        return startNanos + n * 1_000_000_000L / rate;
    }

    /**
     * Sleeps until the intended time of the event, and returns at once when it has passed.
     *
     * @param n the index of the event
     * @return the intended time, not the time of the return
     */
    public long awaitIntended(long n) {
        long intended = intendedNanos(n);
        long wait;
        while ((wait = intended - System.nanoTime()) > 0) {
            LockSupport.parkNanos(wait);
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
        }
        return intended;
    }

    /**
     * @param nanos the length of a run
     * @return how many events the schedule holds in it
     */
    public long eventsIn(long nanos) {
        return nanos * rate / 1_000_000_000L;
    }
}
