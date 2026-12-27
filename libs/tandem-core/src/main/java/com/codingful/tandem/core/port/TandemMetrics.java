package com.codingful.tandem.core.port;

import java.time.Duration;

/**
 * Optional metrics port (LLD-core §2.5, §7). The default is a no-op: {@link #isEnabled()} returns
 * {@code false} and callers guard on it so the off-path costs nothing. A real adapter ships in
 * {@code tandem-micrometer}.
 *
 * <p><b>SPI:</b> the application implements this interface and Tandem calls it. A method added in a
 * minor version is always {@code default}, so an existing implementation keeps working
 * (HLD-api-stability §4.1).
 */
public interface TandemMetrics {

    /** A no-op metrics sink — the default when no adapter is wired. */
    TandemMetrics NOOP = new TandemMetrics() {
    };

    /** {@code true} once a real adapter is wired; callers guard on this so the off-path costs nothing. */
    default boolean isEnabled() {
        return false;
    }

    /** @param pending the current count of {@code PENDING} rows */
    default void recordLag(long pending) {
    }

    /** @param age seconds since the oldest {@code PENDING} row was created */
    default void recordLagAgeSeconds(double age) {
    }

    /** @param n rows successfully published since the last call */
    default void incrementPublished(long n) {
    }

    /** @param count the current count of {@code FAILED} rows — a live reading, not a delta since the last call */
    default void recordFailed(long count) {
    }

    /**
     * @param count {@code PENDING} rows stuck behind a {@code FAILED} row of the same aggregate — a live
     *              reading. Included in the lag gauges too, since they are genuinely waiting; reported
     *              separately because no relay will claim them until an operator intervenes, so a rising
     *              lag with {@code blocked} rising with it means something quite different from a rising
     *              lag with {@code blocked} at zero (§7).
     */
    default void recordBlocked(long count) {
    }

    /** A retriable dispatch failure was retried. */
    default void incrementRetry() {
    }

    /**
     * The relay published an aggregate's events in non-ascending {@code seq} order — the one failure
     * mode of the write-side ordering precondition (HLD §4.2) that nothing else in the design can see
     * (HLD §8). A row published behind one already published for the same aggregate ends up perfectly
     * ordered <i>in the table</i>, so no scan of {@code tandem_outbox} can ever find it after the
     * fact; only the relay, at publish time, witnesses the sequence that actually went out.
     *
     * <p>Counted only for a genuine regression: a row an operator replayed presents identically and is
     * excluded by the relay before this is called, so a non-zero value means the writers to one
     * aggregate were not serialised.
     */
    default void incrementOrderViolation() {
    }

    /**
     * @param latency time from this row's {@code created_at} to its Kafka ack, one sample per
     *                successfully published row. An approximation of the HLD §10 "relay latency"
     *                KPI, not an exact measurement of it: {@code created_at} is set at {@code INSERT},
     *                not at {@code COMMIT}, so a caller transaction that does more work after the
     *                outbox insert makes this reading an upper bound, never an underestimate; and the
     *                two ends are read from different clocks (the database's and the relay's), so a
     *                persistent skew between them shows up here as a constant offset.
     */
    default void recordPublishLatency(Duration latency) {
    }

    /** @param n rows reclaimed because their lease expired */
    default void incrementLeaseExpired(long n) {
    }

    /** @param n worker threads currently running across this instance */
    default void recordActiveWorkers(int n) {
    }

    /**
     * @param age seconds since the least-recently-progressed live worker last completed a claim cycle
     *            (0 when no worker is alive) — the direct signal for a relay that is running but not
     *            making progress (HLD §7), where {@link #recordActiveWorkers} alone cannot tell a
     *            working worker from one merely alive but stuck (e.g. blocked in a database call that
     *            never returns).
     */
    default void recordWorkerCycleAgeSeconds(double age) {
    }

    /** Buckets with PENDING rows but no live owner (§7). */
    default void recordUncoveredBuckets(int n) {
    }

    /**
     * @param n destinations (with Kafka, partitions) that do not answer and for which this instance is holding events
     *          back, as {@link OutboxDispatcher#stopped} named them; 0 once each of them answers again. Always 0 with a
     *          dispatcher that cannot tell.
     * @since 1.1
     */
    default void recordStoppedDestinations(int n) {
    }

    /**
     * The relay discarded an event a failure handler gave up: one call per row written. An operator's discard is not
     * counted.
     *
     * @since 1.1
     */
    default void incrementDiscarded() {
    }

    /**
     * @param suspended whether this instance is refusing to discard events, having discarded too many in a short time;
     *                  always {@code false} without a failure handler
     * @since 1.1
     */
    default void recordDiscardSuspended(boolean suspended) {
    }

    /** A startup config invariant was violated, e.g. {@code rowLease <= delivery.timeout.ms} (LLD-jdbc §3.5). */
    default void recordConfigInvalid(String check) {
    }
}
