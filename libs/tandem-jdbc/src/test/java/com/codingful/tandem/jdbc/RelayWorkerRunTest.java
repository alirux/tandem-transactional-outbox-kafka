package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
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
}
