package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.OutboxRecord;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Limits the discards of one relay instance (LLD-failure-handler §3): past {@code limit} of them in a sliding
 * {@code window} it suspends them, and allows them again once no window of a calm five windows long held more than a
 * fifth of the limit. Every worker of the pool shares one; each start of the pool begins with a new one.
 *
 * <p>A monitor is enough: only platform threads call it, and nothing under it does I/O, the logging included.
 */
final class DiscardGuard {

    private static final Logger LOG = System.getLogger(DiscardGuard.class.getName());

    /** The calm in windows, and the part of the limit a window of it may hold. */
    private static final int HYSTERESIS = 5;

    private enum Verdict { ADMITTED, TRIPPED, REFUSED }

    private final String instanceId;
    private final int limit;
    private final long windowMs;
    private final long windowNanos;
    private final long calmNanos;
    private final LongSupplier nanoTime;

    // While armed, the instants of the discards admitted in the last window; while tripped, those of the requests
    // refused in the last window and since calmSince. Cleared at each change of state, since the two counts differ.
    private final Deque<Long> requests = new ArrayDeque<>();
    private boolean tripped;
    private long calmSince;

    /** @param nanoTime a monotonic clock, compared by difference as {@link System#nanoTime()} is */
    DiscardGuard(String instanceId, int limit, Duration window, LongSupplier nanoTime) {
        this.instanceId = instanceId;
        this.limit = limit;
        // Both conversions saturate where Duration's own would throw.
        this.windowMs = TimeUnit.MILLISECONDS.convert(window);
        this.windowNanos = TimeUnit.NANOSECONDS.convert(window);
        this.calmNanos = windowNanos > Long.MAX_VALUE / HYSTERESIS ? Long.MAX_VALUE : windowNanos * HYSTERESIS;
        this.nanoTime = nanoTime;
    }

    /**
     * Takes a place for one discard, in one step with the count, so concurrent workers never exceed the limit. A place
     * is not given back. A limit of 0 refuses in silence and keeps no state.
     *
     * @return whether the row may be discarded; if not, it is blocked instead
     */
    boolean admit(OutboxRecord record) {
        if (limit == 0) {
            return false;
        }
        boolean rearmed;
        Verdict verdict;
        synchronized (this) {
            long now = nanoTime.getAsLong();   // read inside, so the instants are in order
            rearmed = rearm(now);
            verdict = judge(now);
        }
        if (rearmed) {
            logRearmed();
        }
        if (verdict == Verdict.TRIPPED) {
            LOG.log(Level.ERROR, "Too many discards; failed rows are blocked instead instanceId:" + instanceId
                    + ", limit:" + limit + ", windowMs:" + windowMs + ", rowId:" + record.id()
                    + ", aggregateType:" + record.aggregateType() + ", aggregateId:" + record.aggregateId());
        }
        return verdict == Verdict.ADMITTED;
    }

    /** Under the monitor. */
    private Verdict judge(long now) {
        while (!requests.isEmpty() && now - requests.peekFirst() >= windowNanos) {
            requests.removeFirst();
        }
        if (!tripped) {
            if (requests.size() < limit) {
                requests.addLast(now);
                return Verdict.ADMITTED;
            }
            tripped = true;
            startCalm(now);
            return Verdict.TRIPPED;
        }
        requests.addLast(now);
        if (requests.size() > rearmLimit()) {
            startCalm(now);
        }
        return Verdict.REFUSED;
    }

    /**
     * Under the monitor. It forgets the requests so far, the one that caused it included: they would otherwise make
     * the first request of the calm restart it.
     */
    private void startCalm(long now) {
        calmSince = now;
        requests.clear();
    }

    /** Allows discards again if the calm is over, without waiting for a request. */
    void rearmIfCalm() {
        boolean rearmed;
        synchronized (this) {
            rearmed = rearm(nanoTime.getAsLong());
        }
        if (rearmed) {
            logRearmed();
        }
    }

    /** Under the monitor. */
    private boolean rearm(long now) {
        if (!tripped || now - calmSince < calmNanos) {
            return false;
        }
        tripped = false;
        requests.clear();
        return true;
    }

    private void logRearmed() {
        LOG.log(Level.INFO, "Discards allowed again after a calm period instanceId:" + instanceId + ", limit:" + limit
                + ", windowMs:" + windowMs);
    }

    /** Whether discards are being refused, for the gauge. */
    synchronized boolean suspended() {
        return tripped;
    }

    /** The requests one window of the calm may hold. */
    int rearmLimit() {
        return limit / HYSTERESIS;
    }

    /** How long the requests must stay within {@link #rearmLimit()} for discards to be allowed again. */
    Duration calm() {
        return Duration.ofNanos(calmNanos);
    }
}
