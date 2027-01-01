package com.codingful.tandem.inbox.core.port;

import java.time.Duration;
import java.time.Instant;

/**
 * Metrics of the inbox (HLD-observability §1, LLD-core §3.6). The default is a no-op:
 * {@link #isEnabled()} is {@code false} and the inbox then skips the timing work. The metric names are
 * bound by the adapter. Every call carries the consumer name and {@code ce_source}, never the aggregate.
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface InboxMetrics {

    /** The no-op default. */
    InboxMetrics NOOP = new InboxMetrics() {
    };

    /** @return {@code true} once a real adapter is wired */
    default boolean isEnabled() {
        return false;
    }

    /**
     * An event applied, on commit.
     *
     * @param consumer the consumer name
     * @param source   the producer
     */
    default void applied(String consumer, String source) {
    }

    /**
     * An event discarded by the mark as a redelivery or a republish.
     *
     * @param consumer the consumer name
     * @param source   the producer
     */
    default void duplicate(String consumer, String source) {
    }

    /**
     * A probable ordering violation, under either policy.
     *
     * @param consumer the consumer name
     * @param source   the producer
     */
    default void orderViolation(String consumer, String source) {
    }

    /**
     * An attempt that failed, counted once.
     *
     * @param consumer       the consumer name
     * @param source         the producer
     * @param exceptionClass the fully qualified class of the exception, or {@code none} when the
     *                       transaction ended without committing and no exception passed through the inbox
     */
    default void handlerFailed(String consumer, String source, String exceptionClass) {
    }

    /**
     * A failed record that the framework passed over without the recorded skip.
     *
     * @param consumer the consumer name
     * @param source   the producer of the skipped record
     */
    default void unrecordedSkip(String consumer, String source) {
    }

    /**
     * A partition stopped on a record: it failed, or the {@code FAIL} policy holds it. Called once per
     * record, not at each retry (LLD-observability §2.3); again, with the same {@code since}, when the record
     * fails after the partition was released. This method and {@link #unstuck} are called while the inbox
     * holds the partition's state: they neither wait nor call the inbox.
     *
     * @param consumer  the consumer name
     * @param stream    the stream of the partition
     * @param partition the partition
     * @param since     when the record first failed
     */
    default void stuck(String consumer, String stream, int partition, Instant since) {
    }

    /**
     * A stopped partition moved on: its record committed, the offset went back, or a later record passed it. Or
     * this instance lost it ({@link Inbox#released}).
     *
     * @param consumer  the consumer name
     * @param stream    the stream of the partition
     * @param partition the partition
     */
    default void unstuck(String consumer, String stream, int partition) {
    }

    /**
     * An event skipped by an operator (HLD-recovery §2), counted when its transaction commits.
     *
     * @param consumer the consumer name
     * @param source   the producer of the skipped event
     */
    default void skipped(String consumer, String source) {
    }

    /**
     * @param consumer the consumer name
     * @param source   the producer
     * @param latency  from the start of {@code apply} to the commit
     */
    default void handleLatency(String consumer, String source, Duration latency) {
    }

    /**
     * @param consumer the consumer name
     * @param source   the producer
     * @param latency  from the event's {@code ce_time} to the commit, across two clocks
     */
    default void endToEndLatency(String consumer, String source, Duration latency) {
    }
}
