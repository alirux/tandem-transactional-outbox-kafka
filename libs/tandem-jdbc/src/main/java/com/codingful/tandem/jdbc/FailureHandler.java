package com.codingful.tandem.jdbc;

import java.util.Collection;

/**
 * Decides what happens to an event that can no longer be delivered: its row blocks the aggregate, as it does without a
 * handler, or is discarded and the aggregate goes on without it (HLD-failure-handler §3). Wired with
 * {@link WorkerPool.Builder#failureHandler}.
 *
 * <p>The relay asks once retries are over, never at an attempt that will be repeated, and writes the answer afterwards.
 * It limits the discards of an instance by itself: past {@link RelayConfig#discardGuardLimit()} of them in one
 * {@link RelayConfig#discardGuardWindow()} it blocks the row instead, so a handler always answers what it wants.
 *
 * <p><b>Threads and time.</b> It runs on the relay worker's own thread, outside any transaction, and one instance
 * serves every worker of the pool, so it must be thread-safe. While it runs, the worker's other aggregates wait and the
 * row's lease runs out: it must be quick, and any I/O in it needs a timeout of its own, of a few seconds. Tandem sets
 * none.
 *
 * <p><b>At least once.</b> A decision is kept until it is written, but a relay that dies before writing it leaves the
 * row to be sent and judged again. A side effect must tolerate a repetition.
 *
 * <p><b>When it fails</b>, with an exception or a {@code null} answer, the row is blocked and an {@code ERROR} names it.
 *
 * <p><b>SPI:</b> the application implements this interface and Tandem calls it. A method added in a
 * minor version is always {@code default}, so an existing implementation keeps working
 * (HLD-api-stability §4.1).
 *
 * @since 1.1
 */
@FunctionalInterface
public interface FailureHandler {

    /**
     * Decides the outcome of one event whose retries are over.
     *
     * @param failure the row as it was claimed, and the error of its last attempt
     * @return what to do with the row; never {@code null}, which blocks it as a failure of the handler
     */
    FailureDecision onFailure(FailedDelivery failure);

    /**
     * The built-in handler: it discards an event of a listed type when the message itself cannot be delivered
     * ({@link FailedDelivery#isMessageFault()}), and blocks on every other failure.
     *
     * @param aggregateTypes the aggregate types whose order may be given up, matched exactly, case included; empty
     *                       discards nothing
     * @return the handler
     * @throws NullPointerException     if {@code aggregateTypes} is {@code null}
     * @throws IllegalArgumentException if a type is {@code null} or blank
     */
    static FailureHandler discardMessageFaults(Collection<String> aggregateTypes) {
        return new DiscardMessageFaults(aggregateTypes);
    }
}
