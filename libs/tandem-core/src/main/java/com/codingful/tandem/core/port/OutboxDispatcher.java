package com.codingful.tandem.core.port;

import com.codingful.tandem.core.OutboxRecord;
import java.time.Duration;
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
     * How long the destination of {@code record} has not been answering, if the dispatcher knows that it has stopped.
     *
     * <p>The relay asks before it sends a claimed row. When the destination has stopped, the row waits and goes out
     * later, unsent and with no attempt counted, instead of holding room the other destinations need (LLD-jdbc §3.4).
     * The answer may be a moment late. It must be empty when in doubt: a wrong one holds back a destination that works.
     *
     * <p>Called on the relay's worker threads, once per aggregate claimed, so it must return at once: it never blocks
     * and never sends. A dispatcher that wraps another one delegates this method, or the rows are always sent.
     *
     * @param record the claimed row about to be sent
     * @return how long the destination has been stopped, or empty if it answers or the dispatcher cannot tell
     * @since 1.1
     */
    default Optional<Duration> stoppedFor(OutboxRecord record) {
        return Optional.empty();
    }

    /**
     * How many times a destination reported by {@link #stoppedFor} has stopped being so since this dispatcher was
     * created. It never goes down.
     *
     * <p>The relay reads it all the time: when it has changed, the rows put off for a stopped destination are sent
     * without waiting out the rest of their delay (LLD-jdbc §3.6). A stop that ends without a delivery, because nothing
     * waits on the destination any more, counts too: those rows may be the only ones left to try it with. Called on
     * the relay's worker threads, so it must return at once. A dispatcher that wraps another one delegates this method together with {@link #stoppedFor}, or those rows wait
     * for their whole delay.
     *
     * @return the number of recoveries so far; always 0 when the dispatcher cannot tell
     * @since 1.1
     */
    default long recoveries() {
        return 0;
    }
}
