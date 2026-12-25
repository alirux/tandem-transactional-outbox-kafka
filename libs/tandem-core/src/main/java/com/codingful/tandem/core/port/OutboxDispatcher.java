package com.codingful.tandem.core.port;

import com.codingful.tandem.core.OutboxRecord;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

/**
 * Publish port (LLD-core §2.3), implemented by {@code tandem-kafka}.
 *
 * <p>{@code dispatch} is <b>non-blocking by contract</b>: the returned future completes when the
 * broker acks ({@code acks=all}), or completes <b>exceptionally</b> with an {@link
 * com.codingful.tandem.core.exception.OutboxDispatchException} carrying the retriable/permanent
 * verdict (Q17). Per-aggregate ordering is enforced upstream (the relay only ever has one row per
 * aggregate — its head — in flight; LLD-jdbc §3.3/§3.4), not by blocking here, so the relay can keep
 * many records of <b>distinct aggregates</b> in flight on a single producer.
 *
 * <p>{@link CompletableFuture} is {@code java.util.concurrent} (JDK), so the zero-dependency rule holds.
 *
 * <p><b>SPI:</b> the application implements this interface and Tandem calls it. A method added in a
 * minor version is always {@code default}, so an existing implementation keeps working
 * (HLD-api-stability §4.1).
 */
public interface OutboxDispatcher {

    /**
     * @param record the head-of-chain row to publish
     * @return a future completing on broker ack, or exceptionally with {@link
     *     com.codingful.tandem.core.exception.OutboxDispatchException}
     */
    CompletableFuture<Void> dispatch(OutboxRecord record);

    /**
     * The effective end-to-end delivery timeout this dispatcher enforces per record, if it has one.
     *
     * <p>When present, the relay treats this as the <b>authoritative</b> value for the
     * {@code rowLease > deliveryTimeout} startup invariant (LLD-jdbc §3.5), overriding the value
     * configured on {@code RelayConfig} — so an operator cannot leave the two out of sync and
     * silently pass the safety check against a stale default (the Kafka dispatcher reports its own
     * {@code delivery.timeout.ms} here). Dispatchers without such a concept return
     * {@link OptionalLong#empty()} and the relay falls back to the configured value.
     *
     * @return the enforced delivery timeout in milliseconds, or empty when the dispatcher has none
     */
    default OptionalLong deliveryTimeoutMillis() {
        return OptionalLong.empty();
    }

    /**
     * How long one {@link #dispatch} call may hold the calling thread before the delivery timeout starts, if it can:
     * a Kafka producer waits there for a topic's metadata or for room in its buffer, up to its {@code max.block.ms}.
     *
     * <p>The relay sets this time aside, with {@link #deliveryTimeoutMillis()}, when it decides whether a claimed
     * row's lease still leaves room to send it (LLD-jdbc §3.5). A dispatcher whose call returns at once needs no
     * override.
     *
     * @return the longest time a call may block in milliseconds, or empty when it does not block
     * @since 1.1
     */
    default OptionalLong maxBlockMillis() {
        return OptionalLong.empty();
    }

    /**
     * The destination of {@code record} and how long it has not been answering, if the dispatcher knows that it has
     * stopped.
     *
     * <p>The relay asks before it sends a claimed row. When the destination has stopped, the row waits and goes out
     * later, unsent and with no attempt counted, instead of holding room the other destinations need (LLD-jdbc §3.4).
     * The answer may be a moment late. It must be empty when in doubt: a wrong one holds back a destination that works.
     *
     * <p>Called on the relay's worker threads, once per aggregate claimed, so it must return at once: it never blocks
     * and never sends. A dispatcher that wraps another one delegates this method, or the rows are always sent,
     * together with {@link #isStopped}.
     *
     * @param record the claimed row about to be sent
     * @return the stopped destination, or empty if it answers or the dispatcher cannot tell
     * @since 1.1
     */
    default Optional<StoppedDestination> stopped(OutboxRecord record) {
        return Optional.empty();
    }

    /**
     * Whether a destination that {@link #stopped} named is still stopped.
     *
     * <p>Once it is not, the relay sends the rows it put off for that destination without waiting out the rest of their
     * delay (LLD-jdbc §3.6). A failed attempt to reach the destination is not a recovery: while it is all there is to
     * go by, the answer stays {@code true}, even if {@link #stopped} is empty so that the next row can try again.
     *
     * <p>Called on the relay's worker threads at every cycle, once per destination with rows waiting, so it must return
     * at once: it never blocks and never sends. A dispatcher that wraps another one delegates this method together with
     * {@link #stopped}, or those rows wait for their whole delay.
     *
     * @param destination a {@link StoppedDestination#name()} this dispatcher returned
     * @return {@code false} once the destination answers again; {@code true} while it does not, or when the dispatcher
     *     cannot tell
     * @since 1.1
     */
    default boolean isStopped(String destination) {
        return true;
    }
}
