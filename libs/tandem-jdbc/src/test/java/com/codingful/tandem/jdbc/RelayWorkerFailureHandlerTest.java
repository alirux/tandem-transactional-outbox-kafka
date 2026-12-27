package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import com.codingful.tandem.test.RecordingMetrics;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What a worker does with an event whose retries are over when the application decides (LLD-failure-handler §4, §5). */
class RelayWorkerFailureHandlerTest {

    private static final int BUCKETS = 256;
    private static final int MAX_ATTEMPTS = 3;
    private static final int AMPLE = 100;
    private static final String REASON = "Kept in the archive as card-4111111111111111";
    private static final OutboxDispatchException TOO_LARGE = OutboxDispatchException.messageFault("too large");

    private final ControllableClock clock = ControllableClock.atEpochDay();
    private final InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, MAX_ATTEMPTS, clock);
    private final RecordingDispatcher dispatcher = new RecordingDispatcher();
    private final RecordingMetrics metrics = new RecordingMetrics();
    private final AtomicBoolean stopBegun = new AtomicBoolean();
    private final AtomicInteger asked = new AtomicInteger();
    private LogCapture log;
    private long inserted;

    @BeforeEach
    void captureLog() {
        log = new LogCapture(RelayWorker.class);
    }

    @AfterEach
    void stopCapturing() {
        log.close();
    }

    private RelayWorker worker(OutboxStore store, TandemMetrics metrics, int guardLimit, FailureHandler handler) {
        RelayWorker worker = new RelayWorker(store, dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).maxAttempts(MAX_ATTEMPTS).build(), attempts -> Duration.ZERO,
                metrics, clock, "worker-1", outbox::allBuckets);
        worker.failureHandler(failure -> {
            asked.incrementAndGet();
            return handler.onFailure(failure);
        }, new DiscardGuard("relay-a", guardLimit, Duration.ofMinutes(1), () -> 0L), stopBegun::get);
        return worker;
    }

    private RelayWorker worker(int guardLimit, FailureHandler handler) {
        return worker(outbox, metrics, guardLimit, handler);
    }

    /** The outbox numbers its rows from 1, in write order. */
    private long insert(String aggregateId, long seq) {
        outbox.insert(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").seq(seq)
                .payload("{}".getBytes()).build());
        return ++inserted;
    }

    private long insertUndeliverable(String aggregateId, long seq) {
        long id = insert(aggregateId, seq);
        dispatcher.failRecord(id, TOO_LARGE);
        return id;
    }

    private static void drain(RelayWorker worker) {
        for (int i = 0; i < 1_000; i++) {
            int claimed = worker.cycle(true).claimed();
            if (worker.flushFailures() + claimed == 0) {
                return;
            }
        }
        throw new IllegalStateException("The relay did not quiesce");
    }

    private OutboxStatus statusOf(long id) {
        return outbox.byId(id).status();
    }

    /** The row is claimable again as if this claim had never been. */
    private void assertHandedBack(long id) {
        assertThat(outbox.byId(id)).satisfies(row -> {
            assertThat(row.status()).isEqualTo(OutboxStatus.PENDING);
            assertThat(row.attempts()).isZero();
            assertThat(row.lastError()).isNull();
            assertThat(row.nextAttemptAt()).isNull();
        });
        assertThat(log.at(Level.SEVERE)).isEmpty();
        assertThat(log.at(Level.FINE)).extracting(LogRecord::getMessage)
                .anyMatch(message -> message.startsWith("Failed row handed back unjudged"));
    }

    // --- the decision ---

    @Test
    void GIVEN_an_event_the_application_gives_up_WHEN_the_relay_goes_on_THEN_the_next_event_of_its_aggregate_is_delivered() {
        long undeliverable = insertUndeliverable("order-1", 1);
        long next = insert("order-1", 2);
        long other = insert("order-2", 1);

        drain(worker(AMPLE, failure -> FailureDecision.discard(REASON)));

        OutboxRecord discarded = outbox.byId(undeliverable);
        assertThat(discarded.status()).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(discarded.discardReason()).isEqualTo("relay: " + REASON);
        assertThat(discarded.lastError()).isEqualTo(TOO_LARGE.getMessage());
        assertThat(discarded.attempts()).isEqualTo(1);
        assertThat(statusOf(next)).isEqualTo(OutboxStatus.DONE);
        assertThat(statusOf(other)).isEqualTo(OutboxStatus.DONE);
        assertThat(metrics.discarded()).isEqualTo(1);
        assertThat(log.at(Level.WARNING)).singleElement().satisfies(warning -> {
            assertThat(warning.getMessage())
                    .endsWith("rowId:" + undeliverable + ", aggregateType:Order, aggregateId:order-1, attempts:1");
            assertThat(warning.getThrown()).isSameAs(TOO_LARGE);
        });
        assertThat(log.at(Level.SEVERE)).isEmpty();
        assertThat(log.messages()).as("The application's reason is never logged").noneMatch(m -> m.contains(REASON));
    }

    @Test
    void GIVEN_an_event_the_application_wants_blocked_WHEN_the_relay_goes_on_THEN_its_aggregate_waits_and_no_place_is_taken() {
        long blocked = insertUndeliverable("order-1", 1);
        long next = insert("order-1", 2);
        long discarded = insertUndeliverable("order-2", 1);

        drain(worker(1, failure -> failure.record().id() == blocked
                ? FailureDecision.block() : FailureDecision.discard(REASON)));

        assertThat(statusOf(blocked)).isEqualTo(OutboxStatus.FAILED);
        assertThat(outbox.byId(blocked).lastError()).isEqualTo(TOO_LARGE.getMessage());
        assertThat(statusOf(next)).isEqualTo(OutboxStatus.PENDING);
        assertThat(statusOf(discarded)).as("The only discard allowed was still available").isEqualTo(OutboxStatus.DISCARDED);
        assertThat(metrics.discarded()).isEqualTo(1);
    }

    @Test
    void GIVEN_an_event_that_keeps_failing_WHEN_its_retries_are_over_THEN_the_application_is_asked_once_about_the_last_attempt() {
        long id = insert("order-1", 1);
        dispatcher.failRecord(id, true);
        List<FailedDelivery> failures = new ArrayList<>();

        drain(worker(AMPLE, failure -> {
            failures.add(failure);
            return FailureDecision.discard(REASON);
        }));

        assertThat(failures).singleElement().satisfies(failure -> {
            assertThat(failure.attempts()).isEqualTo(MAX_ATTEMPTS);
            assertThat(failure.isPermanent()).isFalse();
            assertThat(failure.record().id()).isEqualTo(id);
            assertThat(failure.error()).isInstanceOf(OutboxDispatchException.class);
        });
        assertThat(metrics.retries()).isEqualTo(MAX_ATTEMPTS - 1);
        assertThat(outbox.byId(id).attempts()).isEqualTo(MAX_ATTEMPTS);
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.DISCARDED);
    }

    @Test
    void GIVEN_an_application_that_fails_to_answer_WHEN_an_event_fails_for_good_THEN_the_row_is_blocked_and_the_failure_reported() {
        long id = insertUndeliverable("order-1", 1);
        IllegalStateException failure = new IllegalStateException("handler bug");

        drain(worker(AMPLE, ignored -> {
            throw failure;
        }));

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.FAILED);
        assertThat(log.at(Level.SEVERE)).filteredOn(error -> error.getThrown() == failure).singleElement()
                .extracting(LogRecord::getMessage).asString().startsWith("Failure handler failed")
                .endsWith("rowId:" + id + ", aggregateType:Order, aggregateId:order-1, attempts:1");
    }

    @Test
    void GIVEN_an_application_that_answers_nothing_WHEN_an_event_fails_for_good_THEN_the_row_is_blocked_and_the_failure_reported() {
        long id = insertUndeliverable("order-1", 1);

        drain(worker(AMPLE, ignored -> null));

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.FAILED);
        assertThat(log.at(Level.SEVERE)).extracting(LogRecord::getMessage)
                .anyMatch(message -> message.startsWith("Failure handler answered null") && message.contains("rowId:" + id));
    }

    // --- the action and the guard ---

    @Test
    void GIVEN_a_copy_to_make_first_WHEN_an_event_is_discarded_THEN_the_copy_is_made_while_the_row_is_still_held() {
        long id = insertUndeliverable("order-1", 1);
        List<OutboxStatus> statusDuringCopy = new ArrayList<>();

        drain(worker(AMPLE, failure -> FailureDecision.discardAfter(REASON, () -> statusDuringCopy.add(statusOf(id)))));

        assertThat(statusDuringCopy).containsExactly(OutboxStatus.IN_FLIGHT);
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.DISCARDED);
    }

    @Test
    void GIVEN_a_copy_that_fails_WHEN_an_event_is_to_be_discarded_THEN_the_row_is_blocked_and_its_place_is_not_given_back() {
        long uncopied = insertUndeliverable("order-1", 1);
        long later = insertUndeliverable("order-2", 1);
        IOException archiveDown = new IOException("archive down");

        drain(worker(1, failure -> FailureDecision.discardAfter(REASON, () -> {
            throw archiveDown;
        })));

        assertThat(statusOf(uncopied)).isEqualTo(OutboxStatus.FAILED);
        assertThat(statusOf(later)).isEqualTo(OutboxStatus.FAILED);
        assertThat(log.at(Level.SEVERE)).filteredOn(error -> error.getThrown() == archiveDown)
                .as("The second copy was not tried: the guard refused the discard").singleElement()
                .extracting(LogRecord::getMessage).asString().startsWith("Discard action failed")
                .contains("rowId:" + uncopied);
        assertThat(metrics.discarded()).isZero();
    }

    @Test
    void GIVEN_too_many_discards_WHEN_another_event_is_given_up_THEN_it_is_blocked_and_its_copy_is_not_made() {
        long admitted = insertUndeliverable("order-1", 1);
        long refused = insertUndeliverable("order-2", 1);
        List<Long> copied = new ArrayList<>();

        drain(worker(1, failure -> FailureDecision.discardAfter(REASON, () -> copied.add(failure.record().id()))));

        assertThat(copied).containsExactly(admitted);
        assertThat(statusOf(admitted)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(statusOf(refused)).isEqualTo(OutboxStatus.FAILED);
    }

    // --- a decision is kept until it is written ---

    @Test
    void GIVEN_a_database_error_WHEN_the_decision_is_written_again_THEN_the_handler_and_its_action_are_not_repeated() {
        long first = insertUndeliverable("order-1", 1);
        long second = insertUndeliverable("order-2", 1);
        AtomicInteger copies = new AtomicInteger();
        RelayWorker worker = worker(new RefusesOneOutcome(outbox), metrics, 2,
                failure -> FailureDecision.discardAfter(REASON, copies::incrementAndGet));
        worker.cycle(true);

        assertThatThrownBy(worker::flushFailures).hasMessage(RefusesOneOutcome.REFUSED);
        assertThat(statusOf(first)).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(metrics.discarded()).isZero();
        worker.flushFailures();

        assertThat(statusOf(first)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(statusOf(second)).as("The guard counted the first discard once").isEqualTo(OutboxStatus.DISCARDED);
        assertThat(asked).hasValue(2);
        assertThat(copies).hasValue(2);
        assertThat(metrics.discarded()).isEqualTo(2);
    }

    @Test
    void GIVEN_a_database_error_WHEN_a_block_is_written_again_THEN_the_handler_is_not_asked_again_and_the_next_event_has_its_own_answer() {
        long blocked = insertUndeliverable("order-1", 1);
        long discarded = insertUndeliverable("order-2", 1);
        RelayWorker worker = worker(new RefusesOneOutcome(outbox), metrics, AMPLE, failure ->
                failure.record().id() == blocked ? FailureDecision.block() : FailureDecision.discard(REASON));
        worker.cycle(true);

        assertThatThrownBy(worker::flushFailures).hasMessage(RefusesOneOutcome.REFUSED);
        worker.flushFailures();

        assertThat(statusOf(blocked)).isEqualTo(OutboxStatus.FAILED);
        assertThat(statusOf(discarded)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(asked).hasValue(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void GIVEN_a_fatal_error_while_deciding_WHEN_the_worker_comes_back_THEN_the_row_is_blocked_without_asking_again(
            boolean inTheAction) {
        long id = insertUndeliverable("order-1", 1);
        NoClassDefFoundError fatal = new NoClassDefFoundError("com/acme/Archive");
        AtomicInteger copies = new AtomicInteger();
        RelayWorker worker = worker(AMPLE, failure -> {
            if (!inTheAction) {
                throw fatal;
            }
            return FailureDecision.discardAfter(REASON, () -> {
                copies.incrementAndGet();
                throw fatal;
            });
        });
        worker.cycle(true);

        assertThatThrownBy(worker::flushFailures).isSameAs(fatal);
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.IN_FLIGHT);
        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.FAILED);
        assertThat(asked).hasValue(1);
        assertThat(copies).hasValue(inTheAction ? 1 : 0);
        assertThat(log.at(Level.SEVERE)).filteredOn(error -> error.getThrown() == fatal).singleElement()
                .extracting(LogRecord::getMessage).asString()
                .startsWith(inTheAction ? "Discard action failed" : "Failure handler failed").contains("rowId:" + id);
    }

    @Test
    void GIVEN_a_metrics_adapter_that_fails_after_the_write_WHEN_the_worker_goes_on_THEN_the_discard_stands_and_is_not_decided_again() {
        long id = insertUndeliverable("order-1", 1);
        TandemMetrics broken = new TandemMetrics() {
            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            public void incrementDiscarded() {
                throw new IllegalStateException("metrics backend");
            }
        };
        RelayWorker worker = worker(outbox, broken, AMPLE, failure -> FailureDecision.discard(REASON));
        worker.cycle(true);

        assertThatThrownBy(worker::flushFailures).hasMessage("metrics backend");
        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(outbox.byId(id).attempts()).isEqualTo(1);
        assertThat(asked).hasValue(1);
        assertThat(worker.flushFailures()).as("Nothing is left to write").isZero();
    }

    @Test
    void GIVEN_a_row_taken_back_meanwhile_WHEN_its_discard_is_written_THEN_nothing_changes_and_nothing_is_reported() {
        long id = insertUndeliverable("order-1", 1);
        RelayWorker worker = worker(AMPLE, failure -> FailureDecision.discard(REASON));
        worker.cycle(true);
        clock.advance(Duration.ofMinutes(2));
        assertThat(outbox.reclaimExpiredLeases()).isEqualTo(1);

        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.PENDING);
        assertThat(metrics.discarded()).isZero();
        assertThat(log.at(Level.WARNING)).isEmpty();
        assertThat(log.at(Level.FINE)).extracting(LogRecord::getMessage)
                .anyMatch(message -> message.startsWith("Discard not written") && message.contains("rowId:" + id));
    }

    // --- the stop ---

    @Test
    void GIVEN_a_failed_event_not_judged_yet_WHEN_the_relay_stops_THEN_it_is_handed_back_without_asking() {
        long id = insertUndeliverable("order-1", 1);
        RelayWorker worker = worker(AMPLE, failure -> FailureDecision.discard(REASON));
        worker.cycle(true);
        stopBegun.set(true);

        worker.flushFailures();

        assertThat(asked).hasValue(0);
        assertHandedBack(id);
    }

    @Test
    void GIVEN_a_retry_to_record_WHEN_the_relay_stops_THEN_it_is_recorded_as_a_retry() {
        long id = insert("order-1", 1);
        dispatcher.failRecord(id, true);
        RelayWorker worker = worker(AMPLE, failure -> FailureDecision.discard(REASON));
        worker.cycle(true);
        stopBegun.set(true);

        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(id).attempts()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void GIVEN_a_handler_interrupted_by_the_stop_WHEN_it_ends_without_an_answer_THEN_the_row_is_handed_back(
            boolean answersNull) {
        long id = insertUndeliverable("order-1", 1);
        long alsoFailed = insertUndeliverable("order-2", 1);
        RelayWorker worker = worker(AMPLE, failure -> {
            stopBegun.set(true);
            if (answersNull) {
                return null;
            }
            throw new IllegalStateException("interrupted");
        });
        worker.cycle(true);

        worker.flushFailures();

        assertHandedBack(id);
        assertHandedBack(alsoFailed);
        assertThat(asked).hasValue(1);
    }

    @Test
    void GIVEN_a_copy_not_started_WHEN_the_relay_stops_THEN_the_row_is_handed_back_and_no_place_is_taken() {
        long id = insertUndeliverable("order-1", 1);
        AtomicInteger copies = new AtomicInteger();
        AtomicBoolean stopsWhileDeciding = new AtomicBoolean(true);
        RelayWorker worker = worker(1, failure -> {
            stopBegun.set(stopsWhileDeciding.getAndSet(false));
            return FailureDecision.discardAfter(REASON, copies::incrementAndGet);
        });
        worker.cycle(true);

        worker.flushFailures();

        assertHandedBack(id);
        assertThat(copies).hasValue(0);

        stopBegun.set(false);
        drain(worker);
        assertThat(statusOf(id)).as("The only discard allowed was still available").isEqualTo(OutboxStatus.DISCARDED);
    }

    @Test
    void GIVEN_a_copy_interrupted_by_the_stop_WHEN_it_fails_THEN_the_row_is_handed_back() {
        long id = insertUndeliverable("order-1", 1);
        RelayWorker worker = worker(AMPLE, failure -> FailureDecision.discardAfter(REASON, () -> {
            stopBegun.set(true);
            throw new InterruptedException();
        }));
        worker.cycle(true);

        worker.flushFailures();

        assertHandedBack(id);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void GIVEN_an_answer_given_while_the_relay_stops_WHEN_it_needs_nothing_more_THEN_it_is_written(boolean discard) {
        long id = insertUndeliverable("order-1", 1);
        RelayWorker worker = worker(AMPLE, failure -> {
            stopBegun.set(true);
            return discard ? FailureDecision.discard(REASON) : FailureDecision.block();
        });
        worker.cycle(true);

        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(discard ? OutboxStatus.DISCARDED : OutboxStatus.FAILED);
    }

    @Test
    void GIVEN_a_copy_made_and_a_discard_not_written_yet_WHEN_the_relay_stops_THEN_the_discard_is_written() {
        long id = insertUndeliverable("order-1", 1);
        AtomicInteger copies = new AtomicInteger();
        RelayWorker worker = worker(new RefusesOneOutcome(outbox), metrics, AMPLE,
                failure -> FailureDecision.discardAfter(REASON, copies::incrementAndGet));
        worker.cycle(true);
        assertThatThrownBy(worker::flushFailures).hasMessage(RefusesOneOutcome.REFUSED);
        stopBegun.set(true);

        worker.flushFailures();

        assertThat(statusOf(id)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(copies).hasValue(1);
    }

    @Test
    void GIVEN_a_worker_the_stop_interrupted_WHEN_it_writes_its_last_outcomes_THEN_the_database_does_not_see_the_interrupt_and_the_worker_keeps_it() {
        // Two judged rows, a block and a discard made while the stop begins, and one handed back.
        long blocked = insertUndeliverable("order-1", 1);
        long discarded = insertUndeliverable("order-2", 1);
        long unjudged = insertUndeliverable("order-3", 1);
        RefusesInterrupted store = new RefusesInterrupted(outbox);
        RelayWorker worker = worker(store, metrics, AMPLE, failure -> {
            Thread.currentThread().interrupt();
            stopBegun.set(failure.record().id() != blocked);
            return failure.record().id() == blocked ? FailureDecision.block() : FailureDecision.discard(REASON);
        });
        worker.cycle(true);

        boolean interruptedAfter;
        try {
            worker.flushFailures();
        } finally {
            interruptedAfter = Thread.interrupted();   // cleared, or it would leak into the next test
        }

        assertThat(statusOf(blocked)).isEqualTo(OutboxStatus.FAILED);
        assertThat(statusOf(discarded)).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(statusOf(unjudged)).isEqualTo(OutboxStatus.PENDING);
        assertThat(interruptedAfter).isTrue();
    }

    /** A real outbox behind a store that a test makes fail. */
    private abstract static class FaultyStore implements OutboxStore {
        private final InMemoryOutbox outbox;

        FaultyStore(InMemoryOutbox outbox) {
            this.outbox = outbox;
        }

        /** Before each write of an outcome. */
        abstract void beforeWrite();

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            return outbox.claimBatch(buckets, workerId, lease, batchSize);
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            outbox.markDone(claimed);
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            beforeWrite();
            outbox.markForRetry(claimed, error, retryDelay);
        }

        @Override
        public void markFailed(OutboxRecord claimed, String error) {
            beforeWrite();
            outbox.markFailed(claimed, error);
        }

        @Override
        public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
            beforeWrite();
            return outbox.markDiscarded(claimed, reason, error);
        }

        @Override
        public int release(Collection<OutboxRecord> claimed) {
            beforeWrite();
            return outbox.release(claimed);
        }

        @Override
        public int reclaimExpiredLeases() {
            return outbox.reclaimExpiredLeases();
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            return outbox.cleanup(doneBefore, batchSize);
        }
    }

    private static final class RefusesOneOutcome extends FaultyStore {
        static final String REFUSED = "simulated database error";
        private boolean refused;

        RefusesOneOutcome(InMemoryOutbox outbox) {
            super(outbox);
        }

        @Override
        void beforeWrite() {
            if (!refused) {
                refused = true;
                throw new IllegalStateException(REFUSED);
            }
        }
    }

    /** A connection pool that hands no connection to an interrupted thread. */
    private static final class RefusesInterrupted extends FaultyStore {
        RefusesInterrupted(InMemoryOutbox outbox) {
            super(outbox);
        }

        @Override
        void beforeWrite() {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("interrupted while waiting for a connection");
            }
        }
    }
}
