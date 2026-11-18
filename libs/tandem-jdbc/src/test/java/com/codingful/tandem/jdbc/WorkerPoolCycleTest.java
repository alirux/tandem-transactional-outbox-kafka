package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * The relay loop draining a hot aggregate beside cold ones with acks arriving on a thread of their own, as a broker's
 * do: every event is delivered once and in order.
 */
class WorkerPoolCycleTest {

    private static final int BUCKETS = 256;

    @Test
    void GIVEN_a_hot_aggregate_beside_cold_ones_WHEN_the_relay_drains_them_THEN_every_event_goes_out_once_and_in_order()
            throws InterruptedException {
        ScheduledExecutorService broker = Executors.newSingleThreadScheduledExecutor();
        try {
            InMemoryOutbox outbox = new InMemoryOutbox();
            int hot = 60;
            int cold = 10;
            int perCold = 5;
            for (int seq = 1; seq <= hot; seq++) {
                insert(outbox, "order-hot", seq);
            }
            for (int a = 0; a < cold; a++) {
                for (int seq = 1; seq <= perCold; seq++) {
                    insert(outbox, "order-" + a, seq);
                }
            }
            RecordingDispatcher recorder = new RecordingDispatcher();
            OutboxDispatcher dispatcher = record -> recorder.dispatch(record)
                    .thenCompose(ignored -> CompletableFuture.runAsync(() -> { },
                            CompletableFuture.delayedExecutor(1, TimeUnit.MILLISECONDS, broker)));
            RelayConfig cfg = RelayConfig.builder()
                    .bucketCount(BUCKETS).workersPerInstance(4).pollInterval(Duration.ofMillis(10)).build();
            WorkerPool pool = new WorkerPool(outbox, dispatcher, cfg);

            pool.start();
            int total = hot + cold * perCold;
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (outbox.byStatus(OutboxStatus.DONE).size() < total && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
            } finally {
                pool.stop();
            }

            assertThat(outbox.byStatus(OutboxStatus.DONE)).hasSize(total);
            assertThat(recorder.dispatchCount()).isEqualTo(total);
            Map<String, List<Long>> seqsByAggregate = recorder.dispatched().stream()
                    .collect(Collectors.groupingBy(r -> r.aggregateId().value(),
                            Collectors.mapping(OutboxRecord::seq, Collectors.toList())));
            seqsByAggregate.forEach((aggregate, seqs) -> assertThat(seqs).as("order within %s", aggregate).isSorted());
        } finally {
            broker.shutdownNow();
        }
    }

    private static void insert(InMemoryOutbox outbox, String aggregateId, long seq) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq)
                .payload(("p-" + aggregateId + '-' + seq).getBytes()).build());
    }
}
