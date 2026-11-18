package com.codingful.tandem.jdbc;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;

/**
 * Every wait the relay's poll loop can take (LLD-jdbc §3.1), and the whole decision of which one
 * applies. A worker reports the outcome of each cycle and is told how long to wait, so the loop
 * itself holds no timing policy: {@link #waitAfterCycle(boolean, int, int, int, int)} for a cycle that
 * completed and {@link #waitAfterFailedCycle()} for one that threw, exactly one call per iteration.
 * It also decides whether a cycle claims at all ({@link #claimDue()}), which only the draining case
 * ever answers with no.
 *
 * <p>A completed cycle has three outcomes, deliberately kept apart because they answer different
 * questions:
 *
 * <ul>
 *   <li><b>Busy</b>: the claim returned rows, and the idle backoff drops back to
 *       {@code pollIntervalFloor}: the bucket has just proved it is being written to, so the next
 *       row is likely near. A claim that filled its capacity is followed by another at once. One that
 *       left room returned every row claimable at that moment, so a claim at once could only find a
 *       row written in the few milliseconds since, and behind a head of this worker's own still in
 *       flight it would come back empty: while rows are in flight such a cycle takes the draining
 *       pause instead, with the claim still due, so the next claim comes after at most that pause, or
 *       as soon as a send settles and wakes the worker.</li>
 *   <li><b>Draining</b>: the claim returned nothing but publishes are still in flight. A brief fixed
 *       pause, long enough for async completions to land before the loop re-flushes, and it leaves
 *       the idle backoff where it is: outstanding work is not idleness. The pause paces the flush,
 *       not the claim: a claim that found nothing while nothing settled is repeated only on a ramp of
 *       its own, from {@code pollIntervalFloor} up to {@code pollInterval} like the idle one, so a
 *       send held for {@code delivery.timeout.ms} by a slow broker does not have its worker query the
 *       database every few milliseconds for the whole outage. Any outcome written in the meantime
 *       makes the claim due again at once, since an ack is what frees its aggregate's next row.</li>
 *   <li><b>Idle</b>: the claim returned nothing and nothing is in flight. Starts at
 *       {@code pollIntervalFloor} after the last productive claim and grows by
 *       {@code pollBackoffFactor} on each consecutive empty claim, up to {@code pollInterval}, each
 *       wait carrying ±20% jitter. So a worker under a live stream rediscovers work at the floor, and
 *       one whose bucket has genuinely gone quiet settles at the ceiling instead of querying at the
 *       floor forever. A cycle that wrote outcomes does not count as one of those empty claims: it says
 *       only that the rows just settled have no successor yet, and since a settled send wakes the
 *       worker it comes a few milliseconds after the claim that found rows, so counting it would bring
 *       the long waits forward by as much.</li>
 * </ul>
 *
 * <p>A signal cuts across the waits: one of the worker's own sends settling, or a configured
 * {@link WakeupSource} announcing a write, ends a worker's wait early, so the ramp it had climbed does
 * not price the first row arriving out of that silence, and it makes a draining worker's claim due as
 * well ({@link #signalled()}). The ramp is
 * <b>not</b> reset by the signal itself, only by the claim that follows if it finds something: a wake
 * that claims nothing must leave the worker where it was rather than pin it at the floor.
 *
 * <p>A <b>failed cycle</b> is the fourth case: an exponentially growing delay from
 * {@code pollInterval} up to a cap, reset by the first cycle that completes. A dead database
 * otherwise has every worker re-querying and logging a stack trace ten times a second. It is
 * anchored on the ceiling, not on the floor: a broken database is the one case where the relay
 * should back away rather than lean in.
 *
 * <p>The ±20% jitter is narrow on purpose: it is below the growth factor, so successive delays still
 * grow strictly monotonically, and a wait can never collapse towards zero and turn the loop into a
 * spin. It is applied around the ceiling rather than clamped to it, so the idle worst case is what
 * it always was, {@code pollInterval} + 20%. Not thread-safe: each worker thread owns its own
 * instance, which is what makes its counters per-worker rather than shared and contended.
 */
final class PollBackoff {

    /** Fraction by which a computed delay is randomly stretched or shrunk. */
    private static final double JITTER = 0.2;

    /** Failure count past which the exponential can only be the cap; the counter stops there. */
    private static final int SATURATED = 62;

    /**
     * The draining pause: short and fixed, because it is not a poll cadence. The claim found nothing
     * only because this worker's own publishes have not acked yet, and the next thing the loop does is
     * re-flush their outcomes.
     */
    private static final long DRAINING_MILLIS = 5;

    private final long idleFloorMillis;
    private final long idleCeilingMillis;
    private final double growthFactor;
    private final long errorCapMillis;

    private final LongSupplier monotonicMillis;

    private int consecutiveIdle;
    private int consecutiveFailures;
    private int consecutiveDrainingClaims;
    private long nextClaimAtMillis = Long.MIN_VALUE;   // due: every case but draining claims at once

    /**
     * @param pollIntervalFloor where the idle backoff restarts after a productive claim; a value above
     *                          {@code pollInterval} simply never applies, since every wait is capped at
     *                          the ceiling
     * @param pollInterval      ceiling of the idle backoff, and the first delay after a failed cycle
     * @param growthFactor      multiplier applied to the idle backoff per consecutive empty claim
     * @param errorCap          ceiling for the failure backoff; raised to {@code pollInterval} when
     *                          smaller, so the failure delay is never shorter than the idle one
     */
    PollBackoff(Duration pollIntervalFloor, Duration pollInterval, double growthFactor, Duration errorCap) {
        this(pollIntervalFloor, pollInterval, growthFactor, errorCap, () -> System.nanoTime() / 1_000_000);
    }

    /** As above, reading time from {@code monotonicMillis}, which only the draining ramp consults. */
    PollBackoff(Duration pollIntervalFloor, Duration pollInterval, double growthFactor, Duration errorCap,
                LongSupplier monotonicMillis) {
        this.monotonicMillis = monotonicMillis;
        this.idleCeilingMillis = Math.max(1, pollInterval.toMillis());
        this.idleFloorMillis = Math.max(1, pollIntervalFloor.toMillis());
        this.growthFactor = growthFactor;
        this.errorCapMillis = Math.max(this.idleCeilingMillis, errorCap.toMillis());
    }

    /** Whether the next cycle claims, or only flushes the outcomes of the publishes it is draining. */
    boolean claimDue() {
        return monotonicMillis.getAsLong() >= nextClaimAtMillis;
    }

    /** A wakeup ended the wait: whatever the case, the next cycle claims. */
    void signalled() {
        nextClaimAtMillis = Long.MIN_VALUE;
    }

    /**
     * How long to wait after a cycle that completed without throwing, and the only place the three
     * outcomes are told apart. Also marks the progress that resets the failure backoff.
     *
     * @param claimRan whether this cycle claimed, as {@link #claimDue()} told it
     * @param claimed  rows this cycle claimed
     * @param capacity rows the claim was allowed to claim
     * @param settled  outcomes this cycle wrote, acks and failures alike
     * @param inFlight publishes still outstanding for this worker
     * @return milliseconds to wait, or {@code 0} to claim again immediately
     */
    long waitAfterCycle(boolean claimRan, int claimed, int capacity, int settled, int inFlight) {
        consecutiveFailures = 0;
        if (claimed > 0) {
            consecutiveIdle = 0;
            claimNow();
            // A claim that left room took every row claimable then: pause while this worker's sends settle.
            return claimed < capacity && inFlight > 0 ? DRAINING_MILLIS : 0;
        }
        if (inFlight > 0) {
            if (settled > 0) {
                claimNow();
            } else if (claimRan) {
                long delay = idleDelay(consecutiveDrainingClaims);
                if (delay < idleCeilingMillis) {
                    consecutiveDrainingClaims++;
                }
                nextClaimAtMillis = monotonicMillis.getAsLong() + jitter(delay);
            }
            return DRAINING_MILLIS;
        }
        claimNow();
        long delay = idleDelay(consecutiveIdle);
        if (delay < idleCeilingMillis && settled == 0) {
            consecutiveIdle++;   // stops once the ceiling is reached: counting further changes nothing
        }
        return jitter(delay);
    }

    /** How long to wait after a cycle that threw; grows on each successive call until the cap. */
    long waitAfterFailedCycle() {
        claimNow();
        long delay = jitter(boundedExponential(consecutiveFailures));
        if (consecutiveFailures < SATURATED) {
            consecutiveFailures++;   // stops there: counting further would only overflow the shift
        }
        // Jitter is applied before the clamp so the cap is a hard ceiling: an operator reading
        // "capped at reclaimInterval" must not find waits 20% past it.
        return Math.min(delay, errorCapMillis);
    }

    private void claimNow() {
        nextClaimAtMillis = Long.MIN_VALUE;
        consecutiveDrainingClaims = 0;
    }

    /** {@code min(ceiling, floor * factor^steps)}, computed in floating point so the factor need not be integral. */
    private long idleDelay(int steps) {
        double scaled = idleFloorMillis * Math.pow(growthFactor, steps);
        if (!(scaled < idleCeilingMillis)) {   // also catches an overflowed or NaN product
            return idleCeilingMillis;
        }
        return Math.max(1, Math.round(scaled));
    }

    /** {@code min(cap, pollInterval * 2^failures)}, overflow-safe: any large count clamps to the cap. */
    private long boundedExponential(int failures) {
        if (failures >= SATURATED) {
            // The shift below silently truncates from here on. 100 << 62 is 0, not a huge number,
            // which would turn a saturated backoff back into a spin.
            return errorCapMillis;
        }
        // Compared before shifting: a shift that overflows can wrap to any value, zero included (200 << 61
        // is 0), so the result cannot be checked afterwards. ceiling <= cap >> failures guarantees
        // ceiling << failures <= cap.
        if (idleCeilingMillis > errorCapMillis >> failures) {
            return errorCapMillis;
        }
        return idleCeilingMillis << failures;
    }

    /** {@code random[millis * (1 - JITTER), millis * (1 + JITTER)]}, never below 1 ms. */
    private static long jitter(long millis) {
        double spread = millis * JITTER;   // > 0: millis is at least 1
        double jittered = millis + ThreadLocalRandom.current().nextDouble(-spread, spread);
        return Math.max(1, Math.round(jittered));
    }
}
