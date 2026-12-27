package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DiscardGuardTest {

    private static final String INSTANCE = "relay-a";
    private static final int LIMIT = 10;
    private static final Duration WINDOW = Duration.ofMinutes(1);
    private static final Duration CALM = Duration.ofMinutes(5);
    private static final Duration INSTANT = Duration.ofNanos(1);
    private static final OutboxRecord ROW = OutboxRecord.builder().id(42).createdAt(Instant.EPOCH)
            .message(OutboxMessage.builder().aggregateId("note-1").aggregateType("ActivityNote").seq(1)
                    .payload("{}".getBytes()).build())
            .build();

    /** Starts just short of the point where a monotonic clock wraps, which a comparison by value would trip over. */
    private final AtomicLong nanos = new AtomicLong(Long.MAX_VALUE - WINDOW.toNanos() / 2);
    private final LogCapture log = new LogCapture(DiscardGuard.class);

    @AfterEach
    void stopCapturing() {
        log.close();
    }

    private DiscardGuard guard(int limit) {
        return guard(limit, WINDOW);
    }

    private DiscardGuard guard(int limit, Duration window) {
        return new DiscardGuard(INSTANCE, limit, window, nanos::get);
    }

    private void pass(Duration time) {
        nanos.addAndGet(time.toNanos());
    }

    private static int admitted(DiscardGuard guard, int requests) {
        int admitted = 0;
        for (int i = 0; i < requests; i++) {
            admitted += guard.admit(ROW) ? 1 : 0;
        }
        return admitted;
    }

    private DiscardGuard suspendedGuard(int limit) {
        DiscardGuard guard = guard(limit);
        assertThat(admitted(guard, limit + 1)).isEqualTo(limit);
        assertThat(guard.suspended()).isTrue();
        return guard;
    }

    @Test
    void GIVEN_as_many_discards_as_the_limit_WHEN_another_is_requested_THEN_it_is_refused_and_reported_once() {
        DiscardGuard guard = guard(LIMIT);
        assertThat(admitted(guard, LIMIT)).isEqualTo(LIMIT);
        assertThat(guard.suspended()).isFalse();
        assertThat(log.messages()).isEmpty();

        assertThat(guard.admit(ROW)).isFalse();
        assertThat(guard.admit(ROW)).isFalse();

        assertThat(guard.suspended()).isTrue();
        assertThat(log.at(Level.SEVERE)).singleElement().extracting(LogRecord::getMessage).asString()
                .endsWith("instanceId:" + INSTANCE + ", limit:" + LIMIT + ", windowMs:" + WINDOW.toMillis()
                        + ", rowId:" + ROW.id() + ", aggregateType:" + ROW.aggregateType()
                        + ", aggregateId:" + ROW.aggregateId());
    }

    @Test
    void GIVEN_old_discards_WHEN_the_window_slides_past_them_THEN_new_ones_are_admitted() {
        DiscardGuard guard = guard(2);
        assertThat(guard.admit(ROW)).isTrue();
        pass(WINDOW.dividedBy(2));
        assertThat(guard.admit(ROW)).isTrue();
        pass(WINDOW.dividedBy(2));   // the first one is now exactly a window old, the second is not

        assertThat(guard.admit(ROW)).isTrue();
        assertThat(guard.admit(ROW)).as("The second and the third are still in the window").isFalse();
    }

    @Test
    void GIVEN_discards_not_quite_a_window_old_WHEN_another_is_requested_THEN_they_still_count() {
        DiscardGuard guard = guard(1);
        guard.admit(ROW);
        pass(WINDOW.minus(INSTANT));

        assertThat(guard.admit(ROW)).isFalse();
    }

    @Test
    void GIVEN_a_suspended_guard_WHEN_the_requests_stay_between_the_two_limits_THEN_it_stays_suspended() {
        DiscardGuard guard = suspendedGuard(LIMIT);

        // Three in every window: below the limit, above the fifth of it that a calm window may hold.
        for (int i = 0; i < 60; i++) {
            pass(WINDOW.dividedBy(3));
            assertThat(guard.admit(ROW)).as("Request %d", i).isFalse();
            guard.rearmIfCalm();
        }

        assertThat(guard.suspended()).isTrue();
    }

    @Test
    void GIVEN_a_suspended_guard_WHEN_few_requests_arrive_in_each_window_THEN_discards_are_allowed_again() {
        DiscardGuard guard = suspendedGuard(LIMIT);

        // Two in every window, which a calm of a limit of ten tolerates.
        for (int i = 0; i < 9; i++) {
            pass(WINDOW.dividedBy(2));
            assertThat(guard.admit(ROW)).as("Request %d", i).isFalse();
        }
        pass(WINDOW.dividedBy(2));

        assertThat(guard.admit(ROW)).as("The calm has lasted five windows").isTrue();
    }

    @Test
    void GIVEN_a_suspended_guard_WHEN_one_request_follows_at_once_THEN_the_calm_is_not_restarted() {
        DiscardGuard guard = suspendedGuard(LIMIT);
        pass(INSTANT);
        assertThat(guard.admit(ROW)).isFalse();

        pass(CALM.minus(INSTANT));
        guard.rearmIfCalm();

        assertThat(guard.suspended()).isFalse();
    }

    @Test
    void GIVEN_a_calm_almost_over_WHEN_a_burst_arrives_THEN_the_calm_begins_again() {
        DiscardGuard guard = suspendedGuard(LIMIT);
        pass(CALM.minus(INSTANT));
        assertThat(admitted(guard, guard.rearmLimit() + 1)).isZero();

        pass(CALM.minus(INSTANT));
        guard.rearmIfCalm();
        assertThat(guard.suspended()).isTrue();

        pass(INSTANT);
        guard.rearmIfCalm();
        assertThat(guard.suspended()).isFalse();
    }

    @Test
    void GIVEN_a_calm_period_WHEN_no_request_arrives_THEN_discards_are_allowed_again() {
        DiscardGuard guard = suspendedGuard(LIMIT);
        pass(CALM.minus(INSTANT));
        guard.rearmIfCalm();
        assertThat(guard.suspended()).isTrue();

        pass(INSTANT);
        guard.rearmIfCalm();
        guard.rearmIfCalm();

        assertThat(guard.suspended()).isFalse();
        assertThat(log.at(Level.INFO)).singleElement().extracting(LogRecord::getMessage).asString()
                .endsWith("instanceId:" + INSTANCE + ", limit:" + LIMIT + ", windowMs:" + WINDOW.toMillis());
    }

    @Test
    void GIVEN_a_calm_period_nobody_checked_WHEN_a_discard_is_requested_THEN_the_whole_limit_is_available_again() {
        DiscardGuard guard = suspendedGuard(LIMIT);
        pass(CALM.minus(INSTANT));
        guard.admit(ROW);   // refused, and not to be counted among the discards allowed from the next instant on
        pass(INSTANT);

        assertThat(admitted(guard, LIMIT + 1)).isEqualTo(LIMIT);
        assertThat(log.at(Level.INFO)).hasSize(1);
        assertThat(log.at(Level.SEVERE)).as("Suspended twice, reported twice").hasSize(2);
    }

    @Test
    void GIVEN_a_limit_below_five_WHEN_a_single_request_arrives_THEN_the_calm_begins_again() {
        DiscardGuard guard = suspendedGuard(4);
        pass(CALM.minus(INSTANT));
        assertThat(guard.admit(ROW)).isFalse();

        pass(CALM.minus(INSTANT));
        guard.rearmIfCalm();

        assertThat(guard.suspended()).isTrue();
    }

    /** A century is a window the clock can measure, whose five-fold calm it cannot. */
    @ParameterizedTest
    @ValueSource(longs = {100L * 365 * 24 * 3600, Long.MAX_VALUE})
    void GIVEN_the_longest_possible_window_WHEN_the_guard_is_suspended_THEN_it_stays_suspended(long windowSeconds) {
        DiscardGuard guard = guard(1, Duration.ofSeconds(windowSeconds));
        assertThat(admitted(guard, 2)).isEqualTo(1);

        pass(Duration.ofDays(365));
        guard.rearmIfCalm();

        assertThat(guard.suspended()).isTrue();
    }

    @Test
    void GIVEN_a_limit_of_zero_WHEN_discards_are_requested_THEN_all_are_refused_in_silence() {
        DiscardGuard guard = guard(0);

        assertThat(admitted(guard, 3)).isZero();
        pass(CALM);
        guard.rearmIfCalm();

        assertThat(guard.suspended()).isFalse();
        assertThat(log.messages()).isEmpty();
    }

    @Test
    void GIVEN_many_workers_at_once_WHEN_they_request_discards_THEN_the_limit_is_never_exceeded() throws Exception {
        int workers = 8;
        int requestsEach = 500;
        int limit = workers * requestsEach / 2;
        DiscardGuard guard = guard(limit);
        CyclicBarrier together = new CyclicBarrier(workers);
        ExecutorService threads = Executors.newFixedThreadPool(workers);
        try {
            List<Future<Integer>> counts = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                counts.add(threads.submit(() -> {
                    together.await();
                    return admitted(guard, requestsEach);
                }));
            }
            int admitted = 0;
            for (Future<Integer> count : counts) {
                admitted += count.get();
            }

            assertThat(admitted).isEqualTo(limit);
            assertThat(log.at(Level.SEVERE)).hasSize(1);
        } finally {
            threads.shutdownNow();
        }
    }
}
