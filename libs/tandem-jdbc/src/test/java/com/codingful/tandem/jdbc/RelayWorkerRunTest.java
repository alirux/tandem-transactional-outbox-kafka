package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.StoppedDestination;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The run claim on the worker's side, without a database: how a claimed batch splits into runs, and a store other
 * than {@link JdbcOutboxStore} keeping one row per aggregate. The claim itself and the sending of runs are pinned
 * against PostgreSQL in {@code RunClaimIT}: no other store can lease rows behind a chain's head.
 */
class RelayWorkerRunTest {

    private static final int BUCKETS = 256;
    private static final String HOT = "order-hot";
    private static final String COLD = "order-cold";

    private static OutboxRecord row(long id, String aggregateId, long seq) {
        return OutboxRecord.builder().id(id)
                .message(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").seq(seq)
                        .payload(new byte[0]).build())
                .createdAt(Instant.EPOCH).build();
    }

    @Test
    void GIVEN_a_batch_in_no_particular_order_WHEN_it_is_split_into_runs_THEN_each_run_is_one_aggregate_in_chain_order() {
        OutboxRecord hot1 = row(10, HOT, 1);
        OutboxRecord hot2 = row(12, HOT, 2);
        OutboxRecord hot3 = row(15, HOT, 3);
        OutboxRecord cold1 = row(11, COLD, 1);
        OutboxRecord cold2 = row(14, COLD, 2);

        List<List<OutboxRecord>> runs = RelayWorker.runsOf(List.of(hot3, cold2, hot1, cold1, hot2));

        assertThat(runs).containsExactly(List.of(hot1, hot2, hot3), List.of(cold1, cold2));
    }

    @Test
    void GIVEN_an_empty_batch_WHEN_it_is_split_into_runs_THEN_there_is_no_run() {
        assertThat(RelayWorker.runsOf(List.of())).isEmpty();
    }

    @Test
    void GIVEN_a_run_length_and_a_store_that_cannot_claim_runs_WHEN_the_worker_claims_THEN_it_takes_one_row_per_aggregate_as_without_it() {
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, 3, clock);
        for (long seq = 1; seq <= 3; seq++) {
            outbox.insert(OutboxMessage.builder().aggregateId(HOT).aggregateType("Order").seq(seq)
                    .payload(new byte[0]).build());
        }
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).batchSize(100).maxAttempts(3).build();
        RelayWorker worker = new RelayWorker(outbox, dispatcher, cfg, attempts -> Duration.ZERO, TandemMetrics.NOOP,
                clock, "worker-1", outbox::allBuckets);
        worker.claimRun(16, Runnable::run);

        assertThat(worker.cycle(true).claimed()).isEqualTo(1);
        RelayWorker.Cycle second = worker.cycle(true);

        assertThat(second.written()).isEqualTo(1);
        assertThat(second.claimed()).isEqualTo(1);

        assertThat(dispatcher.dispatched()).extracting(OutboxRecord::seq).containsExactly(1L, 2L);
        assertThat(outbox.byStatus(OutboxStatus.PENDING)).extracting(OutboxRecord::seq).containsExactly(3L);
    }

    @Test
    void GIVEN_a_lease_WHEN_the_time_to_send_a_row_in_is_worked_out_THEN_it_leaves_room_for_the_longest_send() {
        Duration lease = Duration.ofSeconds(60);
        Duration delivery = Duration.ofSeconds(30);

        assertThat(RelayWorker.sendBudget(lease, delivery, Duration.ZERO)).isEqualTo(Duration.ofSeconds(30));
        assertThat(RelayWorker.sendBudget(lease, delivery, Duration.ofSeconds(10))).isEqualTo(Duration.ofSeconds(20));
        // No room for the blocking time: it is left out, or no row but the batch's first would ever go out.
        assertThat(RelayWorker.sendBudget(lease, delivery, Duration.ofSeconds(30))).isEqualTo(Duration.ofSeconds(30));
        assertThat(RelayWorker.sendBudget(lease, delivery, Duration.ofMillis(Long.MAX_VALUE)))
                .isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void GIVEN_a_destination_stopped_for_a_while_WHEN_the_wait_of_its_rows_is_worked_out_THEN_it_grows_with_the_stop_within_its_bounds() {
        double shortest = 0;
        double longest = 0.999_999;

        assertThat(RelayWorker.putOffDelay(Duration.ofSeconds(40), shortest)).isEqualTo(Duration.ofSeconds(20));
        assertThat(RelayWorker.putOffDelay(Duration.ofSeconds(40), longest))
                .isBetween(Duration.ofMillis(39_990), Duration.ofSeconds(40));
        assertThat(RelayWorker.putOffDelay(Duration.ofSeconds(1), shortest)).isEqualTo(Duration.ofSeconds(1));
        assertThat(RelayWorker.putOffDelay(Duration.ZERO, longest)).isEqualTo(Duration.ofSeconds(1));
        // A long stop still spreads its rows, instead of making them all due at the same moment.
        assertThat(RelayWorker.putOffDelay(Duration.ofHours(3), shortest)).isEqualTo(Duration.ofSeconds(150));
        assertThat(RelayWorker.putOffDelay(Duration.ofHours(3), longest))
                .isBetween(Duration.ofSeconds(299), Duration.ofMinutes(5));
    }

    @Test
    void GIVEN_a_store_that_cannot_take_rows_back_WHEN_a_destination_has_stopped_THEN_its_rows_are_sent_and_slow_ones_still_give_their_slot_back() {
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, 3, ControllableClock.atEpochDay());
        for (int i = 0; i < 7; i++) {
            outbox.insert(OutboxMessage.builder().aggregateId("order-" + i).aggregateType("Order").unsequenced()
                    .payload(new byte[0]).build());
        }
        List<Long> sent = new ArrayList<>();
        OutboxDispatcher silent = new OutboxDispatcher() {
            @Override
            public CompletableFuture<Void> dispatch(OutboxRecord record) {
                sent.add(record.id());
                return new CompletableFuture<>();
            }

            @Override
            public Optional<StoppedDestination> stopped(OutboxRecord record) {
                return Optional.of(StoppedDestination.of("silent", Duration.ofSeconds(40)));
            }
        };
        AtomicLong nanos = new AtomicLong();
        RelayWorker worker = new RelayWorker(outbox, silent, RelayConfig.builder().bucketCount(BUCKETS).batchSize(1)
                .build(), attempts -> Duration.ZERO, TandemMetrics.NOOP, ControllableClock.atEpochDay(), "worker-1",
                outbox::allBuckets, nanos::get);

        for (int i = 0; i < 7; i++) {
            worker.cycle(true);
            worker.flushFailures();
            assertThat(worker.cycle(true).claimed()).as("The slot is taken for a second").isZero();
            nanos.addAndGet(Duration.ofMillis(1_001).toNanos());
        }

        assertThat(sent).containsExactly(1L, 2L, 3L, 4L, 5L);
        assertThat(outbox.byStatus(OutboxStatus.IN_FLIGHT)).hasSize(5);
    }
}
