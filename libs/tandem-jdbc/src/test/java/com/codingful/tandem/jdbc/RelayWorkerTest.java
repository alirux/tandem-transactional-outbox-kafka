package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import com.codingful.tandem.test.RecordingMetrics;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RelayWorkerTest {

    private static final int BUCKETS = 256;
    private static final int MAX_ATTEMPTS = 3;

    private ControllableClock clock;
    private InMemoryOutbox outbox;
    private RecordingDispatcher dispatcher;
    private RelayConfig cfg;

    @BeforeEach
    void setUp() {
        clock = ControllableClock.atEpochDay();
        outbox = new InMemoryOutbox(BUCKETS, MAX_ATTEMPTS, clock);
        dispatcher = new RecordingDispatcher();
        cfg = RelayConfig.builder().bucketCount(BUCKETS).batchSize(100).maxAttempts(MAX_ATTEMPTS).build();
    }

    /** A worker owning every bucket, with a fixed 10s backoff so retry timing is deterministic. */
    private RelayWorker worker() {
        Supplier<Set<Integer>> allBuckets = outbox::allBuckets;
        return new RelayWorker(outbox, dispatcher, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", allBuckets);
    }

    private RelayWorker worker(BackoffStrategy backoff, TandemMetrics metrics) {
        return new RelayWorker(outbox, dispatcher, cfg, backoff, metrics, clock, "worker-1", outbox::allBuckets);
    }

    private void insert(String aggregateId, long seq) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq)
                .payload(("p-" + aggregateId + '-' + seq).getBytes()).build());
    }

    /** Drive the worker to quiescence (auto-completing dispatcher settles synchronously). */
    private void drain(RelayWorker worker) {
        int guard = 0;
        while (true) {
            int claimed = worker.cycle(true).claimed();
            worker.flushDone();
            worker.flushFailures();
            if (claimed == 0 && worker.inFlight() == 0) {
                return;
            }
            if (++guard > 10_000) {
                throw new IllegalStateException("relay did not quiesce");
            }
        }
    }

    @Test
    void GIVEN_chains_across_aggregates_WHEN_the_relay_runs_THEN_every_event_is_delivered_in_per_aggregate_order() {
        insert("order-1", 1);
        insert("order-1", 2);
        insert("order-1", 3);
        insert("order-2", 1);
        insert("order-2", 2);

        drain(worker());

        assertThat(outbox.byStatus(OutboxStatus.DONE)).hasSize(5);
        // Within each aggregate, the published seqs are strictly increasing.
        Map<String, List<Long>> seqsByAggregate = dispatcher.dispatched().stream()
                .collect(Collectors.groupingBy(r -> r.aggregateId().value(),
                        Collectors.mapping(OutboxRecord::seq, Collectors.toList())));
        assertThat(seqsByAggregate.get("order-1")).containsExactly(1L, 2L, 3L);
        assertThat(seqsByAggregate.get("order-2")).containsExactly(1L, 2L);
    }

    @Test
    void GIVEN_a_pending_chain_WHEN_one_relay_cycle_runs_THEN_only_the_head_of_each_aggregate_is_published() {
        insert("order-1", 1);   // id 1 — head
        insert("order-1", 2);   // id 2 — blocked
        insert("order-2", 1);   // id 3 — head

        RelayWorker worker = worker();
        worker.cycle(true);
        worker.flushDone();

        // Only the two heads were published in the first cycle; the blocked successor was not.
        assertThat(dispatcher.dispatchedIds()).containsExactly(1L, 3L);
    }

    @Test
    void GIVEN_a_permanently_failing_head_WHEN_the_relay_runs_THEN_only_that_aggregate_is_blocked() {
        insert("order-1", 1);   // id 1 — will fail permanently
        insert("order-1", 2);   // id 2 — blocked behind the poison head
        insert("order-2", 1);   // id 3 — unaffected
        dispatcher.failRecord(1, false);

        drain(worker());

        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.FAILED);
        assertThat(outbox.byId(2).status()).isEqualTo(OutboxStatus.PENDING);   // gated by the FAILED head
        assertThat(outbox.byId(3).status()).isEqualTo(OutboxStatus.DONE);
    }

    @Test
    void GIVEN_a_retriable_failure_WHEN_the_relay_runs_THEN_the_row_backs_off_then_succeeds_once_due() {
        insert("order-1", 1);
        dispatcher.failRecord(1, true, 1);   // fail once retriably, then succeed

        RelayWorker worker = worker();
        drain(worker);

        // After the first (failed) attempt it is PENDING again, scheduled 10s out — not yet retried.
        OutboxRecord afterFailure = outbox.byId(1);
        assertThat(afterFailure.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(afterFailure.attempts()).isEqualTo(1);
        assertThat(afterFailure.nextAttemptAt()).isEqualTo(clock.instant().plus(Duration.ofSeconds(10)));

        // Once the backoff elapses, the retry succeeds.
        clock.advance(Duration.ofSeconds(11));
        drain(worker);
        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.DONE);
    }

    @Test
    void GIVEN_a_row_that_keeps_failing_retriably_WHEN_the_attempt_ceiling_is_reached_THEN_it_is_failed() {
        insert("order-1", 1);
        dispatcher.failRecord(1, true);   // always retriable

        // Zero backoff so each retry is immediately due within a single drain.
        RelayWorker worker = worker(attempts -> Duration.ZERO, TandemMetrics.NOOP);
        drain(worker);

        OutboxRecord row = outbox.byId(1);
        assertThat(row.status()).isEqualTo(OutboxStatus.FAILED);
        assertThat(row.attempts()).isEqualTo(MAX_ATTEMPTS);
        assertThat(dispatcher.dispatchCount()).isEqualTo(MAX_ATTEMPTS);
    }

    @Test
    void GIVEN_a_batch_of_distinct_aggregates_WHEN_dispatch_is_in_flight_THEN_they_overlap_before_any_is_marked_done() {
        insert("order-1", 1);
        insert("order-2", 1);
        insert("order-3", 1);
        dispatcher.manualCompletion();

        RelayWorker worker = worker();
        int claimed = worker.cycle(true).claimed();

        // All three distinct aggregates are in flight at once (the per-shard concurrency window).
        assertThat(claimed).isEqualTo(3);
        assertThat(worker.inFlight()).isEqualTo(3);
        assertThat(dispatcher.pendingCount()).isEqualTo(3);
        assertThat(worker.flushDone()).isZero();   // nothing acked yet
        assertThat(outbox.byStatus(OutboxStatus.IN_FLIGHT)).hasSize(3);

        dispatcher.completeAll();
        assertThat(worker.inFlight()).isZero();
        assertThat(worker.flushDone()).isEqualTo(3);
        assertThat(outbox.byStatus(OutboxStatus.DONE)).hasSize(3);
    }

    @Test
    void GIVEN_the_in_flight_window_is_full_WHEN_the_relay_claims_again_THEN_nothing_more_is_claimed_until_an_ack_frees_room() {
        cfg = RelayConfig.builder().bucketCount(BUCKETS).batchSize(2).maxAttempts(MAX_ATTEMPTS).build();
        insert("order-1", 1);
        insert("order-2", 1);
        insert("order-3", 1);
        dispatcher.manualCompletion();
        RelayWorker worker = worker();

        assertThat(worker.cycle(true).claimed()).isEqualTo(2);
        assertThat(worker.cycle(true).claimed()).isZero();
        assertThat(worker.inFlight()).isEqualTo(2);
        assertThat(outbox.byStatus(OutboxStatus.PENDING)).hasSize(1);

        dispatcher.completeNext();
        assertThat(worker.cycle(true).claimed()).isEqualTo(1);
    }

    @Test
    void GIVEN_acked_rows_already_recorded_as_delivered_WHEN_the_next_cycle_has_no_new_acks_THEN_nothing_is_recorded_again() {
        insert("order-1", 1);
        RelayWorker worker = worker();
        worker.cycle(true);

        assertThat(worker.flushDone()).isEqualTo(1);
        assertThat(worker.flushDone()).isZero();
    }

    @Test
    void GIVEN_metrics_enabled_WHEN_a_publish_fails_retriably_THEN_the_retry_is_counted() {
        insert("order-1", 1);
        dispatcher.failRecord(1, true, 1);
        RecordingMetrics metrics = new RecordingMetrics();
        RelayWorker worker = worker(attempts -> Duration.ofSeconds(10), metrics);

        worker.cycle(true);
        worker.flushFailures();

        assertThat(metrics.retries()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_dispatcher_failing_with_an_error_that_carries_no_verdict_WHEN_the_relay_handles_it_THEN_the_row_is_retried() {
        insert("order-1", 1);
        OutboxDispatcher unexpected = record -> CompletableFuture.failedFuture(new IllegalStateException("connection reset"));
        RelayWorker worker = new RelayWorker(outbox, unexpected, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        worker.cycle(true);
        worker.flushFailures();

        OutboxRecord row = outbox.byId(1);
        assertThat(row.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(row.attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_dispatcher_that_returns_no_future_WHEN_the_relay_publishes_THEN_the_row_is_retried_and_its_slot_is_freed() {
        // A slot held by a publish that can never complete is lost for the life of the worker: enough of
        // them and it claims nothing at all.
        insert("order-1", 1);
        OutboxDispatcher broken = record -> null;
        RelayWorker worker = new RelayWorker(outbox, broken, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        worker.cycle(true);
        worker.flushFailures();

        assertThat(worker.inFlight()).isZero();
        OutboxRecord row = outbox.byId(1);
        assertThat(row.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(row.attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_dispatcher_that_throws_an_error_WHEN_the_relay_publishes_THEN_the_error_still_ends_the_cycle_but_the_row_is_retried_and_its_slot_is_freed() {
        // The error still escapes, so the supervisor restarts the worker thread (§3.1); the worker it
        // restarts is this same instance, which must not carry the lost publish into its next life.
        insert("order-1", 1);
        LinkageError fatal = new LinkageError("broker client class failed to load");
        OutboxDispatcher broken = record -> {
            throw fatal;
        };
        RelayWorker worker = new RelayWorker(outbox, broken, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        assertThatThrownBy(() -> worker.cycle(true)).isSameAs(fatal);
        worker.flushFailures();

        assertThat(worker.inFlight()).isZero();
        OutboxRecord row = outbox.byId(1);
        assertThat(row.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(row.attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_store_that_cannot_take_rows_back_WHEN_a_send_dies_of_an_error_THEN_the_rows_behind_it_are_left_to_their_lease() {
        insert("order-1", 1);
        insert("order-2", 1);
        OutboxDispatcher broken = record -> {
            throw new LinkageError("broker client class failed to load");
        };
        RelayWorker worker = new RelayWorker(outbox, broken, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        assertThatThrownBy(() -> worker.cycle(true)).isInstanceOf(LinkageError.class);
        worker.flushFailures();

        assertThat(worker.inFlight()).isZero();
        assertThat(outbox.byId(2).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
    }

    @Test
    void GIVEN_a_permanent_failure_reported_through_a_dependent_stage_WHEN_the_relay_handles_it_THEN_the_row_fails_without_a_retry() {
        // A dependent stage of a failed future completes with the failure wrapped in a
        // CompletionException: the verdict must still be read from the dispatcher's own exception.
        insert("order-1", 1);
        OutboxDispatcher wrapping = record -> CompletableFuture.<Void>failedFuture(
                new OutboxDispatchException("rejected by the broker", false)).thenApply(ignored -> null);
        RelayWorker worker = new RelayWorker(outbox, wrapping, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        worker.cycle(true);
        worker.flushFailures();

        OutboxRecord row = outbox.byId(1);
        assertThat(row.status()).isEqualTo(OutboxStatus.FAILED);
        assertThat(row.attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failed_dispatch_WHEN_not_yet_flushed_THEN_the_store_is_untouched_until_flushFailures() {
        // The completion handler runs on the dispatcher's I/O thread and must not do JDBC: it only
        // enqueues the failure; the store write happens in flushFailures() on the worker thread.
        insert("order-1", 1);
        dispatcher.failRecord(1, true);

        RelayWorker worker = worker();
        worker.cycle(true);   // auto mode settles the future (exceptionally) synchronously

        assertThat(worker.inFlight()).isZero();                                  // completion already ran…
        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.IN_FLIGHT);   // …but wrote nothing yet

        assertThat(worker.flushFailures()).isEqualTo(1);
        OutboxRecord afterFlush = outbox.byId(1);
        assertThat(afterFlush.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(afterFlush.attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_metrics_enabled_WHEN_the_relay_publishes_and_retries_THEN_the_counts_are_recorded() {
        insert("order-1", 1);   // succeeds
        insert("order-2", 1);   // fails permanently
        dispatcher.failRecord(2, false);
        RecordingMetrics metrics = new RecordingMetrics();

        drain(worker(attempts -> Duration.ZERO, metrics));

        assertThat(metrics.published()).isEqualTo(1);
        // Not retried: a permanent failure never calls incrementRetry. failed.count itself is not
        // this worker's job — it's a live read of the store (WorkerPool.metricsTick, LLD-jdbc §4),
        // not something RelayWorker reports per event, so it is exercised at that level instead.
        assertThat(metrics.retries()).isZero();
    }

    @Test
    void GIVEN_metrics_enabled_WHEN_a_row_is_published_THEN_publish_latency_is_the_gap_from_created_at_to_ack() {
        insert("order-1", 1);   // createdAt stamped at the clock's current instant
        clock.advance(Duration.ofMillis(250));   // dispatch settles synchronously at the advanced instant
        RecordingMetrics metrics = new RecordingMetrics();

        drain(worker(attempts -> Duration.ZERO, metrics));

        assertThat(metrics.publishLatencies()).containsExactly(Duration.ofMillis(250));
    }

    @Test
    void GIVEN_metrics_enabled_WHEN_a_dispatch_fails_permanently_THEN_no_publish_latency_is_recorded() {
        insert("order-1", 1);
        dispatcher.failRecord(1, false);
        RecordingMetrics metrics = new RecordingMetrics();

        drain(worker(attempts -> Duration.ZERO, metrics));

        assertThat(metrics.publishLatencies()).isEmpty();
    }

    @Test
    void GIVEN_a_mix_of_successes_and_failures_WHEN_the_relay_runs_THEN_ok_and_ko_are_tallied_separately() {
        insert("order-1", 1);   // succeeds
        insert("order-2", 1);   // fails permanently
        insert("order-3", 1);   // succeeds
        dispatcher.failRecord(2, false);

        RelayWorker worker = worker(attempts -> Duration.ZERO, TandemMetrics.NOOP);
        drain(worker);

        assertThat(worker.okCount()).isEqualTo(2);
        assertThat(worker.koCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_row_that_is_retried_before_succeeding_WHEN_the_relay_runs_THEN_every_attempt_counts_toward_ko_or_ok() {
        insert("order-1", 1);
        dispatcher.failRecord(1, true, 1);   // fail once retriably, then succeed

        RelayWorker worker = worker(attempts -> Duration.ZERO, TandemMetrics.NOOP);
        drain(worker);

        // Two attempts total: the failed one and the retry that succeeded.
        assertThat(worker.koCount()).isEqualTo(1);
        assertThat(worker.okCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_only_a_multiple_of_the_configured_threshold_WHEN_checked_THEN_it_crosses_the_log_boundary() {
        assertThat(RelayWorker.crossesLogThreshold(9, 10)).isFalse();
        assertThat(RelayWorker.crossesLogThreshold(10, 10)).isTrue();
        assertThat(RelayWorker.crossesLogThreshold(11, 10)).isFalse();
        assertThat(RelayWorker.crossesLogThreshold(20, 10)).isTrue();
        assertThat(RelayWorker.crossesLogThreshold(1, 1)).isTrue();
    }

    @Test
    void GIVEN_a_progress_log_threshold_of_one_row_WHEN_the_relay_runs_THEN_every_outcome_still_crosses_it_without_losing_the_tally() {
        insert("order-1", 1);   // succeeds
        insert("order-2", 1);   // fails permanently
        insert("order-3", 1);   // succeeds
        dispatcher.failRecord(2, false);
        RelayConfig lowThreshold = RelayConfig.builder()
                .bucketCount(BUCKETS).batchSize(100).maxAttempts(MAX_ATTEMPTS).logEveryRows(1).build();
        RelayWorker worker = new RelayWorker(outbox, dispatcher, lowThreshold,
                attempts -> Duration.ZERO, TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        drain(worker);

        assertThat(worker.okCount()).isEqualTo(2);
        assertThat(worker.koCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_published_event_WHEN_recording_its_delivery_fails_once_THEN_the_next_cycle_records_it_without_publishing_it_again() {
        insert("order-1", 1);
        long id = outbox.all().get(0).id();
        DeliveryRecordFailsOnceStore store = new DeliveryRecordFailsOnceStore(outbox);
        RelayWorker worker = new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        worker.cycle(true);
        assertThatThrownBy(worker::flushDone).isInstanceOf(IllegalStateException.class);
        worker.flushDone();

        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.DONE);
        assertThat(dispatcher.dispatchCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failed_publish_WHEN_recording_its_retry_fails_once_THEN_the_next_cycle_records_it_for_retry() {
        insert("order-1", 1);
        long id = outbox.all().get(0).id();
        dispatcher.failRecord(id, true);
        DeliveryRecordFailsOnceStore store = new DeliveryRecordFailsOnceStore(outbox, true);
        RelayWorker worker = new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ofSeconds(10),
                TandemMetrics.NOOP, clock, "worker-1", outbox::allBuckets);

        worker.cycle(true);
        assertThatThrownBy(worker::flushFailures).isInstanceOf(IllegalStateException.class);
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(worker.flushFailures()).isEqualTo(1);

        OutboxRecord recorded = outbox.byId(id);
        assertThat(recorded.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(recorded.attempts()).isEqualTo(1);
        assertThat(recorded.lastError()).isNotBlank();
        assertThat(worker.flushFailures()).isZero();
    }

    /** A database that rejects the first write recording deliveries, as a brief outage would, and then recovers. */
    private static final class DeliveryRecordFailsOnceStore implements OutboxStore {
        private final InMemoryOutbox delegate;
        private final boolean failRetryWrite;
        private boolean failed;

        DeliveryRecordFailsOnceStore(InMemoryOutbox delegate) {
            this(delegate, false);
        }

        /** @param failRetryWrite whether the failing write is the one recording a retry rather than a delivery */
        DeliveryRecordFailsOnceStore(InMemoryOutbox delegate, boolean failRetryWrite) {
            this.delegate = delegate;
            this.failRetryWrite = failRetryWrite;
        }

        private void failOnce() {
            if (!failed) {
                failed = true;
                throw new IllegalStateException("database briefly unreachable");
            }
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            return delegate.claimBatch(buckets, workerId, lease, batchSize);
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            delegate.markDone(claimed);
        }

        @Override
        public void markDoneBatch(Collection<OutboxRecord> claimed) {
            if (!failRetryWrite) {
                failOnce();
            }
            delegate.markDoneBatch(claimed);
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            if (failRetryWrite) {
                failOnce();
            }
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
}
