package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class PollBackoffTest {

    private static final Duration FLOOR = Duration.ofMillis(10);
    private static final Duration POLL = Duration.ofMillis(100);
    private static final double FACTOR = 2.0;
    private static final Duration CAP = Duration.ofSeconds(5);
    private static final int SAMPLES = 200;
    private static final int CAPACITY = 100;

    @Test
    void GIVEN_a_two_hundred_millisecond_poll_interval_WHEN_the_database_fails_for_many_cycles_THEN_retry_waits_remain_schedulable() {
        PollBackoff backoff = new PollBackoff(FLOOR, Duration.ofMillis(200), FACTOR, CAP);
        for (int failure = 0; failure < 100; failure++) {
            assertThat(backoff.waitAfterFailedCycle()).as("failure index %s", failure)
                    .isBetween(1L, CAP.toMillis());
        }
    }

    private static PollBackoff backoff() {
        return new PollBackoff(FLOOR, POLL, FACTOR, CAP);
    }

    @Test
    void GIVEN_a_bucket_under_a_live_stream_WHEN_a_worker_waits_after_delivering_rows_THEN_it_waits_the_floor() {
        PollBackoff backoff = backoff();
        for (int i = 0; i < SAMPLES; i++) {
            backoff.waitAfterCycle(true, 20, CAPACITY, 0, 0);

            assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(8L, 12L);
        }
    }

    @Test
    void GIVEN_a_bucket_that_has_gone_quiet_WHEN_claim_after_claim_finds_nothing_THEN_the_wait_climbs_to_the_configured_interval() {
        // The point of the ramp: a worker must not keep querying at the floor for a bucket nobody is
        // writing to, which is what the idle query load is paid for.
        PollBackoff backoff = backoff();

        List<Long> climbing = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            climbing.add(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0));   // 10, 20, 40, 80, all below the ceiling
        }

        // ±20% jitter stays under the doubling factor, so the climb is strictly monotonic.
        assertThat(climbing).isSorted().doesNotHaveDuplicates();
        assertThat(climbing.get(0)).isBetween(8L, 12L);
        List<Long> settled = new ArrayList<>();
        for (int i = 0; i < SAMPLES; i++) {
            settled.add(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0));
        }
        assertThat(settled).allSatisfy(wait -> assertThat(wait).isBetween(80L, 120L));
    }

    @Test
    void GIVEN_a_worker_that_had_gone_quiet_WHEN_a_claim_finally_returns_rows_THEN_the_next_wait_is_the_floor_again() {
        PollBackoff backoff = backoff();
        for (int i = 0; i < 20; i++) {
            backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0);   // climb to the ceiling and stay there
        }

        backoff.waitAfterCycle(true, 20, CAPACITY, 0, 0);

        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(8L, 12L);
    }

    @Test
    void GIVEN_a_floor_configured_above_the_interval_WHEN_a_worker_waits_THEN_the_interval_still_bounds_the_wait() {
        // The ceiling is what an operator sizes the idle load against, so it wins over a floor set
        // carelessly above it rather than silently multiplying that load.
        PollBackoff backoff = new PollBackoff(Duration.ofMillis(500), POLL, FACTOR, CAP);
        backoff.waitAfterCycle(true, 20, CAPACITY, 0, 0);

        for (int i = 0; i < SAMPLES; i++) {
            assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(80L, 120L);
        }
    }

    @Test
    void GIVEN_a_floor_equal_to_the_interval_WHEN_a_worker_waits_THEN_every_wait_is_that_interval() {
        // The documented way back to a fixed poll interval: no ramp, exactly the pre-adaptive timing.
        PollBackoff backoff = new PollBackoff(POLL, POLL, FACTOR, CAP);

        for (int i = 0; i < SAMPLES; i++) {
            assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(80L, 120L);
        }
    }

    @Test
    void GIVEN_a_gentler_growth_factor_WHEN_a_worker_keeps_finding_nothing_THEN_it_climbs_in_smaller_steps() {
        PollBackoff backoff = new PollBackoff(FLOOR, POLL, 1.5, CAP);

        long third = 0;
        for (int i = 0; i < 3; i++) {
            third = backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0);   // 10, 15, 23
        }

        // Deliberately no monotonicity assertion here: at 1.5 the jitter windows of consecutive steps
        // overlap, which is the trade the factor makes and not a defect.
        assertThat(third).isBetween(18L, 28L);   // a doubling factor would be at 40 by now
    }

    @Test
    void GIVEN_a_claim_that_returned_rows_WHEN_the_cycle_ends_THEN_the_worker_claims_again_without_waiting() {
        // The busy regime: work still remains, so the loop must not sleep at all between batches. A
        // per-cycle sleep here would cap a worker at batchSize/wait rows per second.
        PollBackoff backoff = backoff();

        assertThat(backoff.waitAfterCycle(true, CAPACITY, CAPACITY, 0, CAPACITY)).isZero();
    }

    @Test
    void GIVEN_a_claim_that_left_room_in_its_batch_WHEN_its_rows_are_in_flight_THEN_the_worker_pauses_briefly_and_then_claims() {
        // A claim that left room returned everything claimable: a claim at once could only come back empty behind
        // the worker's own in-flight heads, so it takes the draining pause, with the claim still due afterwards.
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);

        assertThat(backoff.waitAfterCycle(true, 1, CAPACITY, 0, 1)).isEqualTo(5L);

        assertThat(backoff.claimDue()).isTrue();
    }

    @Test
    void GIVEN_a_claim_that_left_room_in_its_batch_WHEN_every_row_it_claimed_has_already_settled_THEN_the_worker_claims_again_without_waiting() {
        // Nothing in flight: no completion is coming to end a pause, and the rows just settled may have freed more.
        PollBackoff backoff = backoff();

        assertThat(backoff.waitAfterCycle(true, 3, CAPACITY, 3, 0)).isZero();
    }

    @Test
    void GIVEN_a_cycle_that_writes_acks_and_claims_nothing_WHEN_the_worker_waits_THEN_the_backoff_grows_only_from_the_next_empty_claim() {
        // Writing the last acks and finding no successor is not a sign of a quiet bucket: the wait after it and the
        // one after the first claim that finds nothing are both the floor, and only then does the backoff grow.
        PollBackoff backoff = backoff();

        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 1, 0)).isBetween(8L, 12L);
        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(8L, 12L);
        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(16L, 24L);
    }

    @Test
    void GIVEN_publishes_still_in_flight_WHEN_a_claim_finds_nothing_THEN_the_worker_pauses_briefly_instead_of_backing_off() {
        // Nothing to claim only because this worker's own publishes have not acked yet. That is not
        // idleness: it waits just long enough for completions to land, and the idle backoff must not
        // advance, or a worker draining a burst would be treated as a bucket nobody is writing to.
        PollBackoff backoff = backoff();

        for (int i = 0; i < SAMPLES; i++) {
            assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 3)).isEqualTo(5L);
        }

        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isBetween(8L, 12L);
    }

    private static PollBackoff backoff(AtomicLong nowMillis) {
        return new PollBackoff(FLOOR, POLL, FACTOR, CAP, nowMillis::get);
    }

    /** Advances the clock a millisecond at a time until the next claim is due; returns how far it went. */
    private static long millisUntilClaimDue(PollBackoff backoff, AtomicLong nowMillis) {
        long waited = 0;
        while (!backoff.claimDue()) {
            nowMillis.incrementAndGet();
            waited++;
        }
        return waited;
    }

    @Test
    void GIVEN_a_publish_the_broker_never_answers_WHEN_claim_after_claim_finds_nothing_THEN_the_claims_space_out_up_to_the_interval() {
        // The flush keeps its 5 ms pause, but repeating a claim that found nothing at that pace is a
        // query every 5 ms for as long as the broker holds the send: the claim climbs the floor-to-
        // interval ramp instead, and the cycles in between only flush.
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);

        List<Long> gaps = new ArrayList<>();
        for (int claim = 0; claim < 6; claim++) {
            assertThat(backoff.claimDue()).isTrue();
            assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1)).isEqualTo(5L);
            gaps.add(millisUntilClaimDue(backoff, nowMillis));
        }

        assertThat(gaps.get(0)).isBetween(8L, 12L);
        assertThat(gaps.get(1)).isBetween(16L, 24L);
        assertThat(gaps.get(2)).isBetween(32L, 48L);
        assertThat(gaps.get(3)).isBetween(64L, 96L);
        assertThat(gaps.subList(4, 6)).allSatisfy(gap -> assertThat(gap).isBetween(80L, 120L));
    }

    @Test
    void GIVEN_a_draining_worker_waiting_for_its_next_claim_WHEN_its_cycles_only_flush_THEN_the_claim_comes_when_it_was_due() {
        // A cycle that skipped the claim learned nothing about the backlog, so it must neither push
        // the claim further out nor bring it forward.
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1);
        long due = millisUntilClaimDue(backoff, nowMillis);
        nowMillis.addAndGet(-due);   // back to the instant of that empty claim

        for (long elapsed = 0; elapsed + 5 < due; elapsed += 5) {
            nowMillis.addAndGet(5);
            assertThat(backoff.claimDue()).isFalse();
            backoff.waitAfterCycle(false, 0, CAPACITY, 0, 1);
        }

        assertThat(millisUntilClaimDue(backoff, nowMillis)).isBetween(1L, 5L);
    }

    @Test
    void GIVEN_a_draining_worker_waiting_for_its_next_claim_WHEN_one_of_its_publishes_settles_THEN_it_claims_on_the_next_cycle() {
        // An ack is what makes its aggregate's next row claimable, so the worker must not sit on it
        // until the ramp comes round; and having found the pipe moving, the ramp starts over.
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);
        for (int claim = 0; claim < 4; claim++) {
            backoff.waitAfterCycle(true, 0, CAPACITY, 0, 2);
            millisUntilClaimDue(backoff, nowMillis);
        }
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 2);
        assertThat(backoff.claimDue()).isFalse();

        assertThat(backoff.waitAfterCycle(false, 0, CAPACITY, 1, 1)).isEqualTo(5L);

        assertThat(backoff.claimDue()).isTrue();
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1);
        assertThat(millisUntilClaimDue(backoff, nowMillis)).isBetween(8L, 12L);
    }

    @Test
    void GIVEN_a_draining_worker_waiting_for_its_next_claim_WHEN_its_last_publish_settles_THEN_it_claims_after_the_idle_wait() {
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1);

        assertThat(backoff.waitAfterCycle(false, 0, CAPACITY, 1, 0)).isBetween(8L, 12L);

        assertThat(backoff.claimDue()).isTrue();
    }

    @Test
    void GIVEN_a_draining_worker_waiting_for_its_next_claim_WHEN_a_wakeup_arrives_THEN_it_claims_on_the_next_cycle() {
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1);
        assertThat(backoff.claimDue()).isFalse();

        backoff.signalled();

        assertThat(backoff.claimDue()).isTrue();
    }

    @Test
    void GIVEN_a_draining_worker_waiting_for_its_next_claim_WHEN_a_cycle_fails_THEN_the_cycle_after_the_failure_wait_claims() {
        AtomicLong nowMillis = new AtomicLong();
        PollBackoff backoff = backoff(nowMillis);
        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 1);
        assertThat(backoff.claimDue()).isFalse();

        backoff.waitAfterFailedCycle();

        assertThat(backoff.claimDue()).isTrue();
    }

    @Test
    void GIVEN_several_idle_workers_WHEN_they_wait_between_empty_claims_THEN_they_do_not_all_wait_the_same_time() {
        // The point of the jitter: workers started in the same instant must not keep polling in
        // lockstep for the lifetime of the relay. A fixed sleep would make this set a singleton.
        PollBackoff backoff = backoff();

        Set<Long> distinctWaits = new HashSet<>();
        for (int i = 0; i < SAMPLES; i++) {
            distinctWaits.add(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0));
        }

        assertThat(distinctWaits).hasSizeGreaterThan(1);
    }

    @Test
    void GIVEN_a_worker_failing_every_cycle_WHEN_it_keeps_failing_THEN_each_wait_is_longer_than_the_last() {
        PollBackoff backoff = backoff();

        List<Long> waits = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            waits.add(backoff.waitAfterFailedCycle());
        }

        assertThat(waits.get(0)).isBetween(80L, 120L);   // the first failure waits the poll interval
        assertThat(waits).isSorted();                    // ±20% jitter stays under the doubling factor
        assertThat(waits).doesNotHaveDuplicates();
    }

    @Test
    void GIVEN_a_database_that_stays_down_WHEN_a_worker_has_failed_many_times_THEN_the_wait_stops_at_the_cap() {
        PollBackoff backoff = backoff();
        for (int i = 0; i < 20; i++) {
            backoff.waitAfterFailedCycle();   // saturate
        }

        List<Long> saturated = new ArrayList<>();
        for (int i = 0; i < SAMPLES; i++) {
            saturated.add(backoff.waitAfterFailedCycle());
        }

        // The cap is a hard ceiling: jitter is applied before the clamp, so a saturated worker waits
        // within 20% below it and never past it.
        assertThat(saturated).allSatisfy(wait -> assertThat(wait).isBetween(4_000L, CAP.toMillis()));
        assertThat(Collections.max(saturated)).isEqualTo(CAP.toMillis());
    }

    @Test
    void GIVEN_a_worker_that_had_been_failing_WHEN_one_cycle_completes_THEN_the_next_failure_waits_from_the_floor_again() {
        // Recovery must be as fast as the first failure was: a transient blip that resolves must not
        // leave the worker sleeping at the cap the next time it stumbles.
        PollBackoff backoff = backoff();
        for (int i = 0; i < 10; i++) {
            backoff.waitAfterFailedCycle();
        }

        backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0);   // one cycle completes, however little it found

        assertThat(backoff.waitAfterFailedCycle()).isBetween(80L, 120L);
    }

    @Test
    void GIVEN_a_cap_below_the_poll_interval_WHEN_a_worker_fails_THEN_it_still_waits_the_poll_interval() {
        // reclaimInterval can legitimately be configured shorter than pollInterval; a failure backoff
        // shorter than the idle one would retry a broken database faster than a healthy idle poll.
        PollBackoff backoff = new PollBackoff(FLOOR, POLL, FACTOR, Duration.ofMillis(10));

        for (int i = 0; i < 5; i++) {
            assertThat(backoff.waitAfterFailedCycle()).isBetween(80L, 120L);
        }
    }

    @Test
    void GIVEN_a_sub_millisecond_poll_interval_WHEN_a_worker_waits_THEN_it_still_yields_rather_than_spinning() {
        PollBackoff backoff = new PollBackoff(Duration.ZERO, Duration.ZERO, FACTOR, Duration.ZERO);

        assertThat(backoff.waitAfterCycle(true, 0, CAPACITY, 0, 0)).isEqualTo(1);
        assertThat(backoff.waitAfterFailedCycle()).isEqualTo(1);
    }
}
