package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The worker's cycle: the acks marked DONE before the claim, and the wake when a send settles. */
class RelayWorkerCycleTest {

    private static final int BUCKETS = 256;
    private static final int MAX_ATTEMPTS = 3;
    private static final String HOT = "order-hot";

    private ControllableClock clock;
    private InMemoryOutbox outbox;
    private RecordingDispatcher dispatcher;
    private RelayConfig cfg;

    @BeforeEach
    void setUp() {
        clock = ControllableClock.atEpochDay();
        outbox = new InMemoryOutbox(BUCKETS, MAX_ATTEMPTS, clock);
        dispatcher = new RecordingDispatcher().manualCompletion();
        cfg = RelayConfig.builder().bucketCount(BUCKETS).batchSize(100).maxAttempts(MAX_ATTEMPTS).build();
    }

    private RelayWorker worker(OutboxStore store) {
        return new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ofSeconds(10), TandemMetrics.NOOP, clock,
                "worker-1", outbox::allBuckets);
    }

    private void insert(String aggregateId, long seq) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq)
                .payload(("p-" + aggregateId + '-' + seq).getBytes()).build());
    }

    @Test
    void GIVEN_an_aggregate_whose_head_was_acked_WHEN_the_next_cycle_runs_THEN_it_marks_the_head_done_and_sends_the_next_row() {
        insert(HOT, 1);
        insert(HOT, 2);
        RelayWorker worker = worker(outbox);
        assertThat(worker.cycle(true).claimed()).isEqualTo(1);
        OutboxRecord head = dispatcher.completeNext();

        RelayWorker.Cycle cycle = worker.cycle(true);

        assertThat(cycle.written()).isEqualTo(1);
        assertThat(cycle.claimed()).isEqualTo(1);
        assertThat(outbox.byStatus(OutboxStatus.DONE)).extracting(OutboxRecord::id).containsExactly(head.id());
        assertThat(dispatcher.dispatched()).extracting(OutboxRecord::seq).containsExactly(1L, 2L);
    }

    @Test
    void GIVEN_a_draining_worker_whose_claim_is_not_due_WHEN_an_ack_is_waiting_THEN_it_is_written_and_the_row_it_freed_is_claimed() {
        // The draining ramp spaces out claims nothing has freed; an ack frees its aggregate's next row.
        insert(HOT, 1);
        insert(HOT, 2);
        RelayWorker worker = worker(outbox);
        worker.cycle(true);
        dispatcher.completeNext();

        RelayWorker.Cycle cycle = worker.cycle(false);

        assertThat(cycle.written()).isEqualTo(1);
        assertThat(cycle.claimed()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_draining_worker_whose_claim_is_not_due_WHEN_nothing_was_acked_THEN_it_does_not_claim() {
        insert(HOT, 1);
        RelayWorker worker = worker(outbox);
        worker.cycle(true);
        insert("order-cold", 1);   // claimable, but this cycle's claim is not due

        RelayWorker.Cycle cycle = worker.cycle(false);

        assertThat(cycle.written()).isZero();
        assertThat(cycle.claimed()).isZero();
    }

    @Test
    void GIVEN_a_mark_done_the_database_rejects_WHEN_the_cycle_runs_THEN_nothing_is_claimed_and_the_next_cycle_writes_the_ack_and_claims() {
        insert(HOT, 1);
        insert(HOT, 2);
        MarkDoneFailsOnceStore store = new MarkDoneFailsOnceStore(outbox);
        RelayWorker worker = worker(store);
        worker.cycle(true);
        OutboxRecord head = dispatcher.completeNext();

        assertThatThrownBy(() -> worker.cycle(true)).isInstanceOf(IllegalStateException.class);
        assertThat(store.claimsAfterFailure).isZero();
        assertThat(outbox.byStatus(OutboxStatus.IN_FLIGHT)).extracting(OutboxRecord::id).containsExactly(head.id());

        RelayWorker.Cycle retry = worker.cycle(true);

        assertThat(retry.written()).isEqualTo(1);
        assertThat(retry.claimed()).isEqualTo(1);
        assertThat(dispatcher.dispatched()).extracting(OutboxRecord::seq).containsExactly(1L, 2L);
    }

    @Test
    void GIVEN_a_worker_that_no_longer_owns_any_bucket_WHEN_an_ack_is_waiting_THEN_it_is_written_and_nothing_is_claimed() {
        insert(HOT, 1);
        insert(HOT, 2);
        AtomicReference<Set<Integer>> owned = new AtomicReference<>(outbox.allBuckets());
        RelayWorker worker = new RelayWorker(outbox, dispatcher, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", owned::get);
        worker.cycle(true);
        OutboxRecord head = dispatcher.completeNext();
        owned.set(Set.of());   // its buckets went to another relay, or were paused

        RelayWorker.Cycle cycle = worker.cycle(true);

        assertThat(cycle.written()).isEqualTo(1);
        assertThat(cycle.claimed()).isZero();
        assertThat(outbox.byStatus(OutboxStatus.DONE)).extracting(OutboxRecord::id).containsExactly(head.id());
        assertThat(outbox.byStatus(OutboxStatus.PENDING)).extracting(OutboxRecord::seq).containsExactly(2L);
    }

    @Test
    void GIVEN_a_worker_waiting_on_its_sends_WHEN_one_settles_THEN_it_is_woken_once_the_outcome_is_ready_to_be_written() {
        insert(HOT, 1);
        insert("order-cold", 1);
        RelayWorker worker = worker(outbox);
        List<Integer> inFlightAtSignal = new ArrayList<>();
        worker.onSettled(() -> inFlightAtSignal.add(worker.inFlight()));
        worker.cycle(true);

        dispatcher.completeNext();
        dispatcher.completeNext();

        assertThat(inFlightAtSignal).containsExactly(1, 0);
        assertThat(worker.cycle(true).written()).isEqualTo(2);
    }

    @Test
    void GIVEN_a_send_that_fails_WHEN_it_settles_THEN_the_worker_is_woken_too() {
        insert(HOT, 1);
        dispatcher.failRecord(outbox.all().get(0).id(), true);
        RelayWorker worker = worker(outbox);
        List<Integer> signals = new ArrayList<>();
        worker.onSettled(() -> signals.add(worker.inFlight()));
        worker.cycle(true);

        dispatcher.completeNext();

        assertThat(signals).containsExactly(0);
        assertThat(worker.flushFailures()).isEqualTo(1);
    }

    /** A database that rejects the first mark DONE, as a brief outage would, and counts the claims that follow. */
    private static final class MarkDoneFailsOnceStore implements OutboxStore {
        private final InMemoryOutbox delegate;
        private boolean failed;
        private boolean failing;
        int claimsAfterFailure;

        MarkDoneFailsOnceStore(InMemoryOutbox delegate) {
            this.delegate = delegate;
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            if (failing) {
                claimsAfterFailure++;
            }
            return delegate.claimBatch(buckets, workerId, lease, batchSize);
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            delegate.markDone(claimed);
        }

        @Override
        public void markDoneBatch(Collection<OutboxRecord> claimed) {
            if (!failed) {
                failed = true;
                failing = true;
                throw new IllegalStateException("database briefly unreachable");
            }
            failing = false;
            delegate.markDoneBatch(claimed);
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            delegate.markForRetry(claimed, error, retryDelay);
        }

        @Override
        public void markFailed(OutboxRecord claimed, String error) {
            delegate.markFailed(claimed, error);
        }

        @Override
        public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
            return delegate.markDiscarded(claimed, reason, error);
        }

        @Override
        public int release(Collection<OutboxRecord> claimed) {
            return delegate.release(claimed);
        }

        @Override
        public int reclaimExpiredLeases() {
            return delegate.reclaimExpiredLeases();
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            return delegate.cleanup(doneBefore, batchSize);
        }
    }

    @Test
    void GIVEN_a_store_that_cannot_take_rows_back_WHEN_the_first_send_holds_up_the_batch_THEN_every_claimed_row_is_still_sent() {
        cfg = RelayConfig.builder().bucketCount(BUCKETS).rowLease(Duration.ofMillis(1001)).deliveryTimeoutMs(1000).build();
        insert(HOT, 1);
        insert("order-cold", 1);
        OutboxDispatcher blocking = record -> {
            if (dispatcher.dispatchCount() == 0) {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return dispatcher.dispatch(record);
        };
        RelayWorker worker = new RelayWorker(outbox, blocking, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        assertThat(worker.cycle(true).claimed()).isEqualTo(2);

        assertThat(dispatcher.dispatchCount()).isEqualTo(2);
    }
}
