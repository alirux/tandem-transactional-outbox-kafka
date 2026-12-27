package com.codingful.tandem.core.port;

import com.codingful.tandem.core.LagSnapshot;
import com.codingful.tandem.core.OutboxRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Relay-side persistence port (LLD-core §2.2): poll/claim/update/cleanup over {@code tandem_outbox}.
 * Implemented by {@code tandem-jdbc} (and {@code InMemoryOutbox} for unit tests).
 *
 * <p><b>Provided:</b> Tandem implements this interface and the application calls it. A minor version
 * may add abstract methods, so an application implementing it follows Tandem's minor versions
 * (HLD-api-stability §4.1).
 */
public interface OutboxStore {

    /**
     * Poll the worker's owned virtual buckets for the <b>head of each aggregate's pending chain</b>
     * (the earliest not-yet-DONE row — which also subsumes the poison gate, E2) and mark the batch
     * {@code IN_FLIGHT} for this worker (Q8: virtual-bucket sharding, §4.3/§6).
     *
     * @param buckets   the virtual buckets this worker owns
     * @param workerId  the claiming worker's id (written to {@code locked_by})
     * @param lease     how long the claim is held before it can be reclaimed
     * @param batchSize the maximum number of heads to claim
     */
    List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize);

    /**
     * Mark the row a delivery attempt published {@code DONE}.
     *
     * <p>Fenced to the attempt exactly like {@link #markForRetry}: an ack that arrives after the row
     * was reclaimed changes nothing. It reports a delivery that came before whatever happened to the
     * row since, so it cannot stand for a newer attempt still publishing, nor for a replay an operator
     * requested afterwards (LLD-jdbc §3.4.1). At worst the row is published once more, in order.
     *
     * @param claimed the row exactly as {@link #claimBatch} returned it to the acked attempt
     */
    void markDone(OutboxRecord claimed);

    /**
     * Mark several acked rows {@code DONE} in one call (§3.4.1), each fenced like {@link #markDone}. The
     * rows may span different aggregates (mark-DONE is order-independent), so the relay batches them to
     * cut round-trips. The default loops {@link #markDone}; the JDBC adapter overrides it with a single
     * batched UPDATE.
     *
     * @param claimed the rows exactly as {@link #claimBatch} returned them to the acked attempts
     */
    default void markDoneBatch(Collection<OutboxRecord> claimed) {
        for (OutboxRecord record : claimed) {
            markDone(record);
        }
    }

    /**
     * A retriable failure of one delivery attempt: back to {@code PENDING}, eligible again after
     * {@code retryDelay}.
     *
     * <p>The delay is passed <b>relative</b>, exactly like {@code claimBatch}'s lease: the caller owns
     * the backoff policy, the adapter owns the anchor. The JDBC adapter anchors it on the <b>DB clock</b>
     * ({@code next_attempt_at = now() + retryDelay}), which is also the clock the claim compares against
     * — so a relay whose host clock differs from the DB's cannot make a row due early or late
     * (LLD-jdbc §3.2/§3.6).
     *
     * <p>The outcome is <b>fenced to the attempt</b> that {@code claimed} describes: it changes the row
     * only while that attempt still holds it (the row still carries the lease its claim stamped, {@link
     * OutboxRecord#lockedUntil()}), and does nothing otherwise. A worker that stalls past its
     * lease may report a failure after the row was reclaimed, claimed again and perhaps delivered by
     * another worker, and that late outcome must not reverse what the newer attempt did (LLD-jdbc
     * §3.4.2).
     *
     * @param claimed    the row exactly as {@link #claimBatch} returned it to the failing attempt
     * @param error      the failure reason, recorded as the row's {@code last_error}
     * @param retryDelay how long until the row is due again; {@code null} makes it due immediately
     */
    void markForRetry(OutboxRecord claimed, String error, Duration retryDelay);

    /**
     * A permanent failure of one delivery attempt: {@code FAILED}, which blocks the aggregate until an
     * operator intervenes. Fenced to the attempt exactly like {@link #markForRetry}.
     *
     * @param claimed the row exactly as {@link #claimBatch} returned it to the failing attempt
     * @param error   the failure reason, recorded as the row's {@code last_error}
     */
    void markFailed(OutboxRecord claimed, String error);

    /**
     * One delivery attempt failed for good and the event is given up: {@code DISCARDED}, which does not
     * block the aggregate. Counts the attempt. Fenced to the attempt exactly like {@link #markForRetry}.
     *
     * @param claimed the row exactly as {@link #claimBatch} returned it to the failing attempt
     * @param reason  why the event is given up, recorded as the row's {@code discard_reason}
     * @param error   the failure reason, recorded as the row's {@code last_error}; may be {@code null}
     * @return whether the row was written; {@code false} when the attempt no longer holds it
     * @since 1.1
     */
    boolean markDiscarded(OutboxRecord claimed, String reason, String error);

    /**
     * Hand claimed rows back to {@code PENDING}, with their attempts, last error and due time as they
     * were: no outcome of theirs is recorded. Each row is fenced to its attempt like {@link #markForRetry}.
     *
     * @param claimed the rows exactly as {@link #claimBatch} returned them; empty does nothing
     * @return the rows released; fewer than given when an attempt no longer holds its row
     * @throws NullPointerException if {@code claimed} is {@code null}
     * @since 1.1
     */
    int release(Collection<OutboxRecord> claimed);

    /** Reclaim rows whose lease expired back to {@code PENDING}; returns the count reclaimed. */
    int reclaimExpiredLeases();

    /** Housekeeping: delete {@code DONE} rows older than {@code doneBefore}, up to {@code batchSize}; returns the count deleted. */
    int cleanup(Instant doneBefore, int batchSize);

    /**
     * Read the current backlog for the lag gauges (LLD-jdbc §4). The relay calls this only while a
     * metrics adapter is wired, so a store that cannot answer cheaply may keep the default.
     *
     * @return the reading, or empty if this store does not report lag — the relay then emits nothing
     */
    default Optional<LagSnapshot> lag() {
        return Optional.empty();
    }

    /**
     * Read the current count of {@code FAILED} rows for the {@code failed.count} gauge (HLD §7). Unlike
     * {@link #lag()} this is a live count, not an accumulated total: a row counted here can later leave
     * {@code FAILED} (moved to {@code DISCARDED} by an operator, LLD-core §1.2), and the next reading
     * must reflect that — a running total of failure events would never go back down.
     *
     * @return the count, or empty if this store does not report it — the relay then emits nothing
     */
    default OptionalLong failedCount() {
        return OptionalLong.empty();
    }

    /**
     * Read how many {@code PENDING} rows sit behind a {@code FAILED} row of the same aggregate, for the
     * {@code blocked.count} gauge (HLD §7). These rows are counted by {@link #lag()} like any other, and
     * they are genuinely waiting — but no relay will ever claim them, because a {@code FAILED} head
     * blocks its chain until an operator resolves it. Without this reading the two are indistinguishable:
     * a single terminal failure pins {@code lag.count} above zero and makes {@code lag.age_seconds} climb
     * forever, so an alert on either latches on permanently while the relay is in fact healthy.
     *
     * <p>Deliberately <b>not</b> subtracted from {@link #lag()}: those rows are undelivered events, and a
     * backlog gauge that hid them would report a healthy outbox while an aggregate is completely stalled.
     *
     * @return the count, or empty if this store does not report it — the relay then emits nothing
     */
    default OptionalLong blockedCount() {
        return OptionalLong.empty();
    }

    /**
     * How many times an operator has replayed one row, by primary key — the discriminator that tells a
     * write-side ordering violation from a legitimate replay (HLD §8).
     *
     * <p>Deliberately a <b>separate single-row lookup</b> rather than a column on the claimed record:
     * the relay reads it only when it has already seen a {@code seq} go backwards for an aggregate,
     * which is rare by definition, so the hot claim query stays untouched — and a relay older than the
     * column keeps working against a migrated database (§1.4). Do not "simplify" this by folding
     * {@code replays} into {@code claimBatch}'s projection.
     *
     * @param id the row's primary key
     * @return the lifetime replay count, or empty if the row is gone or this store does not record it
     *         — the relay then raises nothing, since it cannot rule out a replay
     */
    default OptionalInt replaysOf(long id) {
        return OptionalInt.empty();
    }
}
